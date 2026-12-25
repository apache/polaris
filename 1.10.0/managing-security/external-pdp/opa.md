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
title: Open Policy Agent (OPA) Integration
linkTitle: OPA
type: docs
weight: 100
---

This page describes how to integrate Apache Polaris with [Open Policy Agent (OPA)](https://www.openpolicyagent.org/) for external authorization.

## Overview

Open Policy Agent (OPA) is a general-purpose policy engine that enables unified, context-aware policy enforcement across your stack. OPA provides a high-level declarative language (Rego) for authoring policies and APIs to offload policy decision-making from your software.

Key benefits of using OPA with Polaris:

- **Flexible policy language**: Write authorization logic in Rego, a powerful declarative language
- **Centralized policy management**: Manage all policies in a single location
- **Policy testing**: Write unit tests for your authorization policies
- **Rich ecosystem**: Integrate with policy bundles, decision logs, and management tools
- **Attribute-based access control**: Make decisions based on user attributes, resource properties, and environmental context

## Prerequisites

Before configuring OPA integration:

1. **OPA Server**: Deploy and configure an OPA server accessible from Polaris
2. **Policy Definition**: Write and deploy authorization policies to OPA
3. **Network Access**: Ensure Polaris can reach the OPA server

## Quick Start

### 1. Deploy OPA

Deploy OPA server with your policies. For example, using Docker:

```bash
docker run -d \
  --name opa \
  -p 8181:8181 \
  -v $(pwd)/policies:/policies \
  openpolicyagent/opa:latest \
  run --server --addr :8181 /policies
```

### 2. Create a Policy

Create a policy file (e.g., `policies/polaris.rego`):

```rego
package polaris.authz

import future.keywords.if

# Default deny
default allow := false

# Allow admins to do everything
allow if {
    "ADMIN" in input.actor.roles
}

# Allow read operations on tables in analytics catalogs
allow if {
    input.action == "LOAD_TABLE_WITH_READ_DELEGATION"
    some target in input.resource.targets
    some parent in target.parents
    parent.type == "CATALOG"
    startswith(parent.name, "analytics_")
}
```

### 3. Configure Polaris

Add the following to your Polaris configuration:

```properties
# Enable OPA authorization
polaris.authorization.authorizer.type=opa

# OPA server endpoint
polaris.authorization.opa.policy-uri=http://<opa-host>:8181/v1/data/polaris/authz
```

### 4. Restart Polaris

Restart the Polaris service to apply the configuration.

## Configuration Reference

### Basic Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `polaris.authorization.authorizer.type` | Yes | `internal` | Set to `opa` to enable OPA authorization |
| `polaris.authorization.opa.policy-uri` | Yes | - | Full URI to the OPA policy decision endpoint (must be http or https) |

### HTTP Configuration

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `polaris.authorization.opa.http.timeout` | No | `PT2S` | HTTP request timeout (ISO-8601 duration format, e.g., `PT2S`, `PT10S`) |
| `polaris.authorization.opa.http.verify-ssl` | No | `true` | Whether to verify SSL certificates |
| `polaris.authorization.opa.http.trust-store-path` | No | - | Path to the trust store containing CA certificates |
| `polaris.authorization.opa.http.trust-store-password` | No | - | Password for the trust store |

### Context Properties

A common setup is several Polaris deployments, for example one per environment (`qa`, `prod`),
all authorized by the same set of OPA policies. Each deployment needs its own rules, so for every
request OPA must know which deployment it came from in order to look up the right ones. The OPA
input describes who is making the request, what they are doing, and on which resource, but not
which deployment sent it.

Context properties provide this. You set fixed key/value pairs in each deployment's Polaris
configuration, and Polaris adds them to every OPA request under `input.context.properties`:

```properties
polaris.authorization.opa.context-properties.group=example-group
polaris.authorization.opa.context-properties.tier=qa
```

With this configuration, every request sent to OPA contains:

```json
"context": {
  "request_id": "...",
  "realm": "...",
  "properties": {
    "group": "example-group",
    "tier": "qa"
  }
}
```

The policies can then use these values to select the rules for the deployment that sent the
request. For example, with policy data that holds the grants of each deployment:

```json
{
  "grants": {
    "example-group/qa": [
      {"role": "DATA_ENGINEER", "actions": ["LOAD_TABLE_WITH_READ_DELEGATION", "DROP_TABLE_WITHOUT_PURGE"]}
    ],
    "example-group/prod": [
      {"role": "DATA_ENGINEER", "actions": ["LOAD_TABLE_WITH_READ_DELEGATION"]}
    ]
  }
}
```

the following complete policy allows data engineers to drop tables in `qa` but not in `prod`:

```rego
package polaris.authz

import future.keywords.if
import future.keywords.in

default allow := false

deployment := sprintf("%s/%s", [input.context.properties.group, input.context.properties.tier])

allow if {
    some grant in data.grants[deployment]
    grant.role in input.actor.roles
    input.action in grant.actions
}
```

This example fails closed. If a deployment does not set `group` or `tier`, `deployment` is
undefined, no `allow` rule matches, and `default allow := false` denies every request. The same
happens if the values do not match a key in `data.grants` (for example, `QA` instead of `qa`). If
a deployment denies everything, check its context properties first.

To add this to an existing policy, such as the one in [Policy Example](#policy-example), copy only
the `deployment` and `allow` rules. That policy already declares `default allow := false`, and a
package can declare it only once.

The same approach works for identifiers that must be unique across deployments, for example
combining the properties with the catalog name of a table request
(`input.resource.targets[0].parents[0].name`).

The values are read once at startup and are the same for every request. Polaris does not
interpret them. When none are configured, `input.context.properties` is an empty object.

Use lowercase alphanumeric keys (such as `group` or `tier`). Other keys may not map cleanly when
set through environment variables; see
[Configuring Polaris]({{% relref "../../configuration/configuring-polaris" %}}). With the Helm
chart, set these under `advancedConfig`.

{{< alert warning >}}
Context properties are sent to OPA in plaintext and appear in OPA decision logs. Do not use them
for credentials or other secrets.
{{< /alert >}}

### Authentication Configuration

OPA integration supports two authentication modes:

#### No Authentication (default)

No authentication configuration needed if OPA server doesn't require authentication:

```properties
polaris.authorization.opa.auth.type=none
```

#### Bearer Token Authentication

**Static Bearer Token:**

Use a static bearer token:

```properties
polaris.authorization.opa.auth.type=bearer
polaris.authorization.opa.auth.bearer.static-token.value=your-secret-token
```

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `polaris.authorization.opa.auth.type` | No | `none` | Set to `bearer` to enable bearer token authentication |
| `polaris.authorization.opa.auth.bearer.static-token.value` | Yes* | - | The bearer token value (*when using static token) |

**File-Based Bearer Token with Auto-Refresh:**

Use a bearer token from a file with automatic refresh (ideal for JWT tokens):

```properties
polaris.authorization.opa.auth.type=bearer
polaris.authorization.opa.auth.bearer.file-based.path=/var/secrets/token.txt
polaris.authorization.opa.auth.bearer.file-based.refresh-interval=PT5M
polaris.authorization.opa.auth.bearer.file-based.jwt-expiration-refresh=true
polaris.authorization.opa.auth.bearer.file-based.jwt-expiration-buffer=PT1M
```

| Property | Required | Default | Description |
|----------|----------|---------|-------------|
| `polaris.authorization.opa.auth.type` | No | `none` | Set to `bearer` to enable bearer token authentication |
| `polaris.authorization.opa.auth.bearer.file-based.path` | Yes* | - | Path to file containing the bearer token (*when using file-based token) |
| `polaris.authorization.opa.auth.bearer.file-based.refresh-interval` | No | - | How often to refresh the token (ISO-8601 duration, e.g., `PT5M` for 5 minutes). If not set and JWT refresh is disabled, token won't be refreshed |
| `polaris.authorization.opa.auth.bearer.file-based.jwt-expiration-refresh` | No | `true` | Automatically detect JWT tokens and refresh based on expiration time |
| `polaris.authorization.opa.auth.bearer.file-based.jwt-expiration-buffer` | No | `PT1M` | Buffer time before JWT expiration to trigger refresh (ISO-8601 duration) |

**JWT Auto-Refresh**: When `jwt-expiration-refresh` is enabled (default), if the token file contains a valid JWT with an `exp` claim, Polaris will automatically refresh the token shortly before it expires based on the `jwt-expiration-buffer` setting.

### Multiple OPA Tenants

All the `polaris.authorization.opa.*` properties above define the default OPA configuration. Additional,
named OPA configurations ("tenants") can be defined by inserting a tenant key after the
`polaris.authorization.opa` prefix. Each tenant is a self-contained configuration with its own
policy URI, context properties, HTTP and authentication settings.

A realm selects a tenant via the `polaris.authorization.authorizer.<realm>.tenant-key` property;
realms that do not specify a tenant key use the default configuration:

```properties
# Default OPA configuration
polaris.authorization.authorizer.type=opa
polaris.authorization.opa.policy-uri=http://opa:8181/v1/data/polaris/authz

# OPA configuration for realm "finance-realm"
polaris.authorization.authorizer.finance-realm.type=opa
polaris.authorization.authorizer.finance-realm.tenant-key=finance

# OPA tenant "finance", used by realm "finance-realm"
polaris.authorization.opa.finance.policy-uri=http://opa-finance:8181/v1/data/polaris/authz
polaris.authorization.opa.finance.auth.type=bearer
polaris.authorization.opa.finance.auth.bearer.static-token.value=finance-token
```

{{< alert note >}}
Realm-specific authorizer settings do not inherit from the default realm: the `type` must be set
explicitly for every realm that defines a `tenant-key`, otherwise Polaris fails to start.
{{< /alert >}}

The names of the default tenant's properties (`policy-uri`, `context-properties`, `auth` and `http`)
are reserved and cannot be used as tenant keys.

## Policy Development

### Input Document Structure

Polaris sends the following input structure to OPA:

```json
{
  "actor": {
    "principal": "user@example.com",
    "roles": ["role1", "role2"],
    "attributes": {
      "polaris.user.department": "finance",
      "polaris.system.client_id": "abc123"
    }
  },
  "action": "LOAD_TABLE_WITH_READ_DELEGATION",
  "resource": {
    "targets": [
      {
        "type": "TABLE",
        "name": "my_table",
        "parents": [
          {
            "type": "CATALOG",
            "name": "my_catalog"
          },
          {
            "type": "NAMESPACE",
            "name": "schema1"
          }
        ]
      }
    ],
    "secondaries": []
  },
  "context": {
    "request_id": "uuid",
    "realm": "POLARIS",
    "properties": {
      "group": "example-group",
      "tier": "qa"
    }
  }
}
```

#### Actor Object

| Field | Type | Description |
|-------|------|-------------|
| `principal` | string | The principal identifier (e.g., username, service account) |
| `roles` | array | Array of role names assigned to the principal |
| `attributes` | object | Provenance-namespaced string attributes projected after authentication. Keys use `polaris.user.*` for user-defined principal properties, `polaris.system.*` for selected Polaris-managed facts (for example `polaris.system.client_id`), and `polaris.auth.*` for authenticator/IdP assertions. The raw `PrincipalEntity` is not included. Stored user-property values are forwarded as-is, including empty strings; a missing key means the property was not set (or was null), not that it was stored as `""`. |

#### Action Field

The `action` field contains the operation being attempted as a string value from the `PolarisAuthorizableOperation` enum.

For the complete list of available operations, see the [PolarisAuthorizableOperation enum](https://github.com/apache/polaris/blob/main/polaris-core/src/main/java/org/apache/polaris/core/auth/PolarisAuthorizableOperation.java) in the source code.

Common examples include:
- Table operations: `LOAD_TABLE_WITH_READ_DELEGATION`, `LOAD_TABLE_WITH_WRITE_DELEGATION`, `CREATE_TABLE_DIRECT`, `UPDATE_TABLE`, `DROP_TABLE_WITHOUT_PURGE`
- Catalog operations: `CREATE_CATALOG`, `UPDATE_CATALOG`, `DELETE_CATALOG`
- Namespace operations: `CREATE_NAMESPACE`, `UPDATE_NAMESPACE_PROPERTIES`, `DROP_NAMESPACE`

{{< alert warning "Important Policy Considerations" >}}
**Handle All Data Operations Explicitly**: When writing OPA policies, explicitly handle all `PolarisAuthorizableOperation` values that enable catalog, namespace and table operations. Operations not covered by your policy rules will fall through to your default decision. We recommend:
- Setting `default allow := false` to deny by default
- Explicitly allowing only operations your users need

**Internal-Only Operations**: Some operations like `CREATE_POLICY` manage Polaris's internal privilege system. **These should always be denied in OPA policies** since privilege management should be handled through Polaris's native authorization system, not external policies.
{{< /alert >}}

#### Resource Object

| Field | Type | Description |
|-------|------|-------------|
| `targets` | array | Array of target resource objects (primary resources being accessed) |
| `secondaries` | array | Array of secondary resource objects (related resources, if any) |

Each resource object in `targets` or `secondaries` has:

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Resource type (CATALOG, NAMESPACE, TABLE, VIEW, PRINCIPAL, CATALOG_ROLE, etc.) |
| `name` | string | Resource name |
| `parents` | array | Array of parent resource objects in the hierarchy (e.g., catalog and namespace for a table) |

Each parent object has:

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Parent resource type |
| `name` | string | Parent resource name |

#### Context Object

| Field | Type | Description |
|-------|------|-------------|
| `request_id` | string | UUID for correlating requests with logs |
| `realm` | string | Realm identifier, allowing policies to scope decisions by realm |
| `properties` | object | Operator-defined static string properties from `polaris.authorization.opa.context-properties.*`; empty object when none are configured |

### Compatibility

The compatibility guarantees for the OPA integration apply to the authorization requests that
Polaris sends to OPA, that is, the input document described above, with respect to the policies
deployed in your OPA server. They follow the [Semantic Versioning]({{% relref "../../evolution#semantic-versioning" %}})
conventions used by Polaris:

* Adding new fields to the input document is not a major change.
* Renaming or removing an existing field of the input document, or changing its type or meaning,
  is a major change.

OPA ignores fields that a policy does not reference, so policies keep working when new fields
are added. Write policies against the fields they need and do not assume that the input document
contains no other fields.

### Policy Example

```rego
package polaris.authz

import future.keywords.if
import future.keywords.in

default allow := false

# Admin role can perform all catalog, namespace, and table operations
allow if {
    "ADMIN" in input.actor.roles
    input.action in [
        # Catalog operations
        "CREATE_CATALOG",
        "UPDATE_CATALOG",
        "DELETE_CATALOG",
        "LIST_CATALOGS",
        
        # Namespace operations
        "CREATE_NAMESPACE",
        "UPDATE_NAMESPACE_PROPERTIES",
        "DROP_NAMESPACE",
        "LIST_NAMESPACES",
        
        # Table operations
        "CREATE_TABLE_DIRECT",
        "LOAD_TABLE_WITH_READ_DELEGATION",
        "LOAD_TABLE_WITH_WRITE_DELEGATION",
        "UPDATE_TABLE",
        "DROP_TABLE_WITHOUT_PURGE",
        # Add other data operations as needed
    ]
}

# Data engineers can create/read/update tables and namespaces
allow if {
    "DATA_ENGINEER" in input.actor.roles
    input.action in [
        # Table operations
        "CREATE_TABLE_DIRECT",
        "LOAD_TABLE_WITH_READ_DELEGATION",
        "LOAD_TABLE_WITH_WRITE_DELEGATION",
        "UPDATE_TABLE",
        
        # Namespace operations
        "CREATE_NAMESPACE",
        "UPDATE_NAMESPACE_PROPERTIES",
        "LIST_NAMESPACES"
    ]
}

# Analysts can only read tables
allow if {
    "ANALYST" in input.actor.roles
    input.action == "LOAD_TABLE_WITH_READ_DELEGATION"
    some target in input.resource.targets
    target.type == "TABLE"
}
```

{{< alert info "Best Practice" >}}
**Explicit Allow Lists for Data Operations Only**: The example above uses an explicit allow-list approach where only catalog, namespace, and table operations are permitted. Policy and grant operations (like `CREATE_POLICY`) are automatically denied by the `default allow := false` since they're not in any allow rule. This ensures privilege management remains within Polaris's native authorization system, and new operations added in future Polaris versions will be denied by default until you explicitly allow them.
{{< /alert >}}

### Testing Policies

OPA supports policy testing using `opa test`. Create a test file (e.g., `polaris_test.rego`):

```rego
package polaris.authz

import future.keywords.if

test_admin_can_create_catalog if {
    allow with input as {
        "actor": {"principal": "admin", "roles": ["ADMIN"]},
        "action": "CREATE_CATALOG",
        "resource": {
            "targets": [{
                "type": "CATALOG",
                "name": "new_catalog",
                "parents": []
            }],
            "secondaries": []
        },
        "context": {"request_id": "test"}
    }
}

test_data_engineer_can_create_table if {
    allow with input as {
        "actor": {"principal": "engineer", "roles": ["DATA_ENGINEER"]},
        "action": "CREATE_TABLE_DIRECT",
        "resource": {
            "targets": [{
                "type": "TABLE",
                "name": "new_table",
                "parents": [
                    {"type": "CATALOG", "name": "prod"},
                    {"type": "NAMESPACE", "name": "schema1"}
                ]
            }],
            "secondaries": []
        },
        "context": {"request_id": "test"}
    }
}

test_data_engineer_cannot_delete_catalog if {
    not allow with input as {
        "actor": {"principal": "engineer", "roles": ["DATA_ENGINEER"]},
        "action": "DELETE_CATALOG",
        "resource": {
            "targets": [{
                "type": "CATALOG",
                "name": "prod",
                "parents": []
            }],
            "secondaries": []
        },
        "context": {"request_id": "test"}
    }
}

test_analyst_can_read_table if {
    allow with input as {
        "actor": {"principal": "analyst", "roles": ["ANALYST"]},
        "action": "LOAD_TABLE_WITH_READ_DELEGATION",
        "resource": {
            "targets": [{
                "type": "TABLE",
                "name": "data_table",
                "parents": [
                    {"type": "CATALOG", "name": "prod"},
                    {"type": "NAMESPACE", "name": "schema1"}
                ]
            }],
            "secondaries": []
        },
        "context": {"request_id": "test"}
    }
}

test_analyst_cannot_update_table if {
    not allow with input as {
        "actor": {"principal": "analyst", "roles": ["ANALYST"]},
        "action": "UPDATE_TABLE",
        "resource": {
            "targets": [{
                "type": "TABLE",
                "name": "data_table",
                "parents": [
                    {"type": "CATALOG", "name": "prod"},
                    {"type": "NAMESPACE", "name": "schema1"}
                ]
            }],
            "secondaries": []
        },
        "context": {"request_id": "test"}
    }
}
```

Run tests:

```bash
opa test policies/
```

## Additional Resources

- [OPA Documentation](https://www.openpolicyagent.org/docs/latest/)
- [Rego Language Guide](https://www.openpolicyagent.org/docs/latest/policy-language/)
- [OPA Policy Testing](https://www.openpolicyagent.org/docs/latest/policy-testing/)
- [OPA Bundles](https://www.openpolicyagent.org/docs/latest/management-bundles/)
