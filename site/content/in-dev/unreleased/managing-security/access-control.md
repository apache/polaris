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
title: Role-Based Access Control
linkTitle: Access Control
type: docs
weight: 200
---

This section provides information about how access control works for Apache Polaris.

Polaris uses a role-based access control (RBAC) model in which the Polaris administrator assigns access privileges to catalog roles
and then grants access to resources to principals by assigning catalog roles to principal roles.

{{% alert title="Note" color="primary" %}}
For advanced authorization scenarios requiring external policy management or integration with existing policy infrastructure, Polaris supports integration with external Policy Decision Points (PDPs) such as Open Policy Agent (OPA). See [External Policy Decision Point](../external-pdp/) for more information.
{{% /alert %}}

These are the key concepts to understanding access control in Polaris:

- **Securable object**
- **Principal role**
- **Catalog role**
- **Privilege**

## Securable object

A securable object is an object to which access can be granted. Polaris
has the following securable objects:

- Catalog
- Namespace
- Iceberg table
- View
- Policy

## Principal role

A principal role is a resource in Polaris that you can use to logically group Polaris principals together and grant privileges on
securable objects.

Polaris supports a many-to-many relationship between principals and principal roles. For example, to grant the same privileges to
multiple principals, you can assign a single principal role to those principals. Likewise, a principal can be granted 
multiple principal roles.

You don't grant privileges directly to a principal role. Instead, you configure object permissions at the catalog role level, and then grant
catalog roles to a principal role.

The following table shows examples of principal roles that you might configure in Polaris:

| Principal role name | Description |
| -----------------------| ----------- |
| Data_engineer   | A role that is granted to multiple principals for running data engineering jobs. |
| Data_scientist | A role that is granted to multiple principals for running data science or AI jobs. |

## Catalog role

A catalog role belongs to a particular catalog resource in Polaris and specifies a set of permissions for actions on the catalog or objects
in the catalog, such as catalog namespaces or tables. You can create one or more catalog roles for a catalog.

You grant privileges to a catalog role and then grant the catalog role to a principal role to bestow the privileges to one or more principals.

Polaris also supports a many-to-many relationship between catalog roles and principal roles. You can grant the same catalog role to one or more
principal roles. Likewise, a principal role can be granted to one or more catalog roles.

The following table displays examples of catalog roles that you might
configure in Polaris:

| Example Catalog role | Description|
| -----------------------|-----------|
| Catalog administrators   | A role that has been granted multiple privileges to emulate full access to the catalog.  <br/>Principal roles that have been granted this role are permitted to create, alter, read, write, and drop tables in the catalog.  |
| Catalog readers      | A role that has been granted read-only privileges to tables in the catalog.  <br/>Principal roles that have been granted this role are allowed to read from tables in the catalog. |
| Catalog contributor   | A role that has been granted read and write access privileges to all tables that belong to the catalog.  <br/>Principal roles that have been granted this role are allowed to perform read and write operations on tables in the catalog. |

## RBAC model

The following diagram illustrates the RBAC model used by Polaris. For each catalog, the Polaris administrator assigns access
privileges to catalog roles and then grants principals access to resources by assigning catalog roles to principal roles. Polaris
supports a many-to-many relationship between principals and principal roles.

![Diagram that shows the RBAC model for Apache Polaris.](/img/rbac-model.svg "Apache Polaris RBAC model")

## Access control privileges

This section describes the privileges that are available in the Polaris access control model. Privileges are granted to catalog roles, catalog
roles are granted to principal roles, and principal roles are granted to principals to specify the operations that principals can
perform on objects in Polaris.

To grant the full set of privileges (drop, list, read, write, etc.) on an object, you can use the *full privilege* option.

### Table privileges

| Privilege | Description |
| --------- | ----------- |
| TABLE_CREATE | Enables registering a table with the catalog. |
| TABLE_DROP | Enables dropping a table from the catalog. |
| TABLE_LIST | Granting `TABLE_LIST` on a catalog lets a caller list tables in any namespace in that catalog, without a separate grant on each namespace. Granting `TABLE_LIST` on a namespace lets a caller list all tables in that namespace. Granting it on an individual table lets the caller check whether that table exists with a `HEAD` request. For example, `TABLE_LIST` on `sales.orders` is enough for `HEAD` on that table, even without `TABLE_LIST` on `sales`. |
| TABLE_READ_PROPERTIES | Enables reading properties of the table. |
| TABLE_WRITE_PROPERTIES | Enables configuring properties for the table. |
| TABLE_READ_DATA | Enables reading data from the table by receiving short-lived read-only storage credentials from the catalog. |
| TABLE_WRITE_DATA | Enables writing data to the table by receiving short-lived read+write storage credentials from the catalog. |
| TABLE_READ_METRICS | Enables reading table scan and commit metrics reports. Does not grant access to table data. Can be granted on any table, but metrics reports are currently only produced for Iceberg tables. |
| TABLE_FULL_METADATA | Grants all table privileges, except TABLE_READ_DATA, TABLE_WRITE_DATA and TABLE_READ_METRICS, which need to be granted individually. |
| TABLE_ATTACH_POLICY | Enables attaching policy to a table. |
| TABLE_DETACH_POLICY | Enables detaching policy from a table. |

### View privileges

| Privilege | Description |
| --------- | ----------- |
| VIEW_CREATE  | Enables registering a view with the catalog. |
| VIEW_DROP | Enables dropping a view from the catalog. |
| VIEW_LIST | Granting `VIEW_LIST` on a catalog lets a caller list views in any namespace in that catalog, without a separate grant on each namespace. Granting `VIEW_LIST` on a namespace lets a caller list all views in that namespace. Granting it on an individual view lets the caller check whether that view exists with a `HEAD` request. For example, `VIEW_LIST` on `sales.order_summary` is enough for `HEAD` on that view, even without `VIEW_LIST` on `sales`. |
| VIEW_READ_PROPERTIES | Enables reading all the view properties. |
| VIEW_WRITE_PROPERTIES | Enables configuring view properties. |
| VIEW_FULL_METADATA | Grants all view privileges. |

{{< alert warning >}}
Table and view properties are readable metadata. Principals with
`TABLE_READ_PROPERTIES` / `TABLE_FULL_METADATA`, `TABLE_MANAGE_STRUCTURE` or any
fine-grained table update privilege (such as `TABLE_SET_PROPERTIES`), or
`VIEW_READ_PROPERTIES` / `VIEW_FULL_METADATA` can read them. Do not store passwords, tokens, access
keys, or other secrets in table or view properties.
{{< /alert >}}

### Namespace privileges

| Privilege | Description |
| --------- | ----------- |
| NAMESPACE_CREATE | Enables creating a namespace in a catalog. |
| NAMESPACE_DROP | Enables dropping the namespace from the catalog. |
| NAMESPACE_LIST | Enables listing any object in the namespace, including nested namespaces and tables. |
| NAMESPACE_READ_PROPERTIES | Enables reading all the namespace properties. |
| NAMESPACE_WRITE_PROPERTIES | Enables configuring namespace properties. |
| NAMESPACE_FULL_METADATA | Grants all namespace privileges. |
| NAMESPACE_ATTACH_POLICY | Enables attaching policy to a namespace. |
| NAMESPACE_DETACH_POLICY | Enables detaching policy from a namespace. |

### Catalog privileges

| Privilege | Description |
| -----------------------| ----------- |
| CATALOG_MANAGE_ACCESS | Includes the ability to grant or revoke privileges on objects in a catalog to catalog roles, and the ability to grant or revoke catalog roles to or from principal roles. |
| CATALOG_MANAGE_CONTENT | Enables full management of content for the catalog. This privilege encompasses the following privileges:<ul><li>CATALOG_MANAGE_METADATA</li><li>TABLE_FULL_METADATA</li><li>NAMESPACE_FULL_METADATA</li><li>VIEW_FULL_METADATA</li><li>TABLE_WRITE_DATA</li><li>TABLE_READ_DATA</li><li>TABLE_READ_METRICS</li><li>TABLE_READ_LINEAGE</li><li>TABLE_INGEST_LINEAGE</li><li>VIEW_READ_LINEAGE</li><li>VIEW_INGEST_LINEAGE</li><li>CATALOG_READ_PROPERTIES</li><li>CATALOG_WRITE_PROPERTIES</li><li>CATALOG_READ_CONFIG</li></ul> |
| CATALOG_MANAGE_METADATA | Enables full management of the catalog, catalog roles, namespaces, and tables.  |
| CATALOG_READ_CONFIG | Enables calling the Iceberg REST catalog configuration endpoint (`GET /v1/config`) when `polaris.features."ENFORCE_CATALOG_CONFIG_AUTHORIZATION"` is true (default false). Grant this privilege on the catalog. It is also implied by any catalog-content privilege (namespace, table, or view privileges) granted at catalog level. Namespace- or table-scoped grants (for example `TABLE_WRITE_DATA` on one namespace) do not cover `GET /v1/config` and return 403 once enforcement is on. Ranger maps `GET_CATALOG_CONFIG` to `catalog-config-read`. Catalog-level `catalog-properties-read`, `catalog-properties-write`, `catalog-content-manage`, `catalog-metadata-full`, `catalog-metadata-manage`, and `service-access-manage` imply `catalog-config-read`. `catalog-config-read` does not confer `catalog-properties-read`. Operators must re-import `polaris-ranger-servicedef.json` (PUT the service definition); a Polaris upgrade does not update Ranger Admin. The same catalog-level content grant (for example `TABLE_READ_DATA`) allows `GET /v1/config` under internal RBAC and is denied under Ranger, which only honors the catalog-* types listed here. |
| CATALOG_READ_PROPERTIES | Enables listing catalogs and reading properties of the catalog. |
| CATALOG_WRITE_PROPERTIES | Enables configuring catalog properties. |
| CATALOG_ATTACH_POLICY | Enables attaching policy to a catalog. |
| CATALOG_DETACH_POLICY | Enables detaching policy from a catalog. |

### Policy privileges

| Privilege | Description |
| -----------------------| ----------- |
| POLICY_CREATE | Enables creating a policy under specified namespace. |
| POLICY_READ | Enables reading policy content and metadata. |
| POLICY_WRITE | Enables updating the policy details such as its content or description. |
| POLICY_LIST | Enables listing any policy from the catalog. |
| POLICY_DROP | Enables dropping a policy if it is not attached to any resource entity. |
| POLICY_FULL_METADATA | Grants all policy privileges. |
| POLICY_ATTACH | Enables policy to be attached to entities. |
| POLICY_DETACH | Enables policy to be detached from entities. |

### Semantic model privileges

Semantic models use their own privileges, independently of table and view privileges.
The management API supports grants on individual models and at namespace or catalog scope.
Model-scoped grant inspection is deferred; model grants appear in the existing catalog-role
grant listing.

| Privilege | Target | Description |
| --------- | ------ | ----------- |
| SEMANTIC_MODEL_LIST | Namespace | Lists model identifiers in the namespace. |
| SEMANTIC_MODEL_CREATE | Namespace | Creates a model in the namespace. |
| SEMANTIC_MODEL_READ | Semantic model | Reads the model document and metadata. |
| SEMANTIC_MODEL_WRITE | Semantic model | Updates the model document and permits reading it. |
| SEMANTIC_MODEL_DROP | Semantic model | Deletes the model. |
| SEMANTIC_MODEL_FULL_METADATA | Semantic model | Grants list, create, read, update, and drop privileges; list and create apply only at namespace or catalog scope. |
| SEMANTIC_MODEL_MANAGE_GRANTS_ON_SECURABLE | Semantic model | Permits granting privileges on the model to catalog roles. Revocation also requires authority to manage the recipient role's grants. |

Privileges granted on a namespace or catalog apply to descendant models. At these scopes,
`SEMANTIC_MODEL_CREATE`, `SEMANTIC_MODEL_READ`, and `SEMANTIC_MODEL_WRITE`
also permit listing models, matching table and view privileges.
`SEMANTIC_MODEL_FULL_METADATA` grants list, create, read, update, and drop access within that scope.
`CATALOG_MANAGE_METADATA` and `CATALOG_MANAGE_CONTENT` also cover semantic model metadata
operations within their scope. `NAMESPACE_FULL_METADATA` and `CATALOG_FULL_METADATA` cover
namespace and catalog metadata operations, respectively, and do not imply semantic model privileges.
These metadata privileges do not confer grant management. Single-model grants require
`SEMANTIC_MODEL_MANAGE_GRANTS_ON_SECURABLE` on the model. Revocation additionally requires
`CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE` on the recipient role, following policy grant semantics.
`CATALOG_MANAGE_ACCESS` can satisfy these grant-management checks within its scope.
Namespace/catalog grants continue to use the existing namespace/catalog grant-management permissions.

Model authorization is independent of source table/view privileges. Source-access authorization
on create/update and propagated read-time checks are deferred. Model privileges do not grant
access to the underlying tables or views.

Use the existing management grant endpoint
`PUT /api/management/v1/catalogs/{catalogName}/catalog-roles/{catalogRoleName}/grants`
with a namespace grant, for example, to allow reading models in the `sales` namespace:

```json
{
  "grant": {
    "type": "namespace",
    "namespace": ["sales"],
    "privilege": "SEMANTIC_MODEL_READ"
  }
}
```

For catalog-wide access, use `type: "catalog"` and omit `namespace`. To grant access only to
the `revenue` model in the `sales` namespace, use:

```json
{
  "grant": {
    "type": "semantic-model",
    "namespace": ["sales"],
    "semanticModelName": "revenue",
    "privilege": "SEMANTIC_MODEL_READ"
  }
}
```

Single-model grants can provide read, write, drop, full metadata, or grant-management access.
They do not permit listing or creating models in the containing namespace; list and create
privileges must be granted at namespace or catalog scope.
Grant revocation uses the same request body with `POST` to the role's grants endpoint.
The existing role-grants listing returns grants with their model, namespace, or catalog scope.

### Lineage privileges

| Privilege | Target | Description |
| --------- | ------ | ----------- |
| TABLE_READ_LINEAGE | Catalog, namespace, table | Enables querying the lineage graph for a table. |
| TABLE_INGEST_LINEAGE | Catalog, namespace, table | Enables submitting OpenLineage events that record lineage for a table. |
| VIEW_READ_LINEAGE | Catalog, namespace, view | Enables querying the lineage graph for a view. |
| VIEW_INGEST_LINEAGE | Catalog, namespace, view | Enables submitting OpenLineage events that record lineage for a view. |

Lineage is a property of the entity it describes rather than a separate child entity, so these
privileges ride the entity's existing grants. `TABLE_READ_LINEAGE` is also conferred by
`TABLE_READ_PROPERTIES`, `TABLE_READ_DATA`, `TABLE_WRITE_PROPERTIES`, `TABLE_WRITE_DATA`,
`TABLE_FULL_METADATA`, `CATALOG_MANAGE_METADATA`, and `CATALOG_MANAGE_CONTENT`.
`TABLE_INGEST_LINEAGE` is also conferred by the write ones: `TABLE_WRITE_PROPERTIES`,
`TABLE_WRITE_DATA`, `TABLE_FULL_METADATA`, `CATALOG_MANAGE_METADATA`, and `CATALOG_MANAGE_CONTENT`.
Likewise, `VIEW_READ_LINEAGE` is conferred by `VIEW_READ_PROPERTIES`, `VIEW_WRITE_PROPERTIES`,
`VIEW_FULL_METADATA`, `CATALOG_MANAGE_METADATA`, and `CATALOG_MANAGE_CONTENT`, and
`VIEW_INGEST_LINEAGE` by `VIEW_WRITE_PROPERTIES`, `VIEW_FULL_METADATA`, `CATALOG_MANAGE_METADATA`,
and `CATALOG_MANAGE_CONTENT`. A principal that can already read a table or view can therefore read
its lineage, and a principal that can write one can record lineage for it, without an additional
grant.

Table and view lineage are separate privileges so that a grant for one never confers access to the
other: a view privilege granted on a namespace does not expose the lineage of the tables in it, and
the reverse.

The ingest privileges do not confer the read privileges. Ingest is append-only event submission, so
a principal granted only `TABLE_INGEST_LINEAGE` or `VIEW_INGEST_LINEAGE` cannot query the lineage
graph.

Granting any of these privileges on a catalog or namespace covers the matching entities beneath it,
so a namespace-scoped grant satisfies a table- or view-scoped check without a per-entity grant.

## Requests for entities that do not exist

Polaris authorizes every request before it checks that the entity named in the request exists. A
request is therefore answered in this order:

1. Is the caller allowed to perform the operation? If not, the response is `403 Forbidden`, whether
   or not the entity exists.
2. Does the entity exist? If not, the response is `404 Not Found`.
3. Otherwise, the operation is performed.

Step 1 works the same way for an entity that does not exist, because privileges are inherited: a
privilege granted on a catalog or namespace applies to everything beneath it. When the entity does
not exist, Polaris checks the privileges the caller holds on its closest parents that do exist.

In practice, a `404 Not Found` response means that the caller would have been allowed to perform
the operation, had the entity existed.

The following examples use a namespace `sales` that contains a table `orders`, but no table
`invoices`. Loading a table requires `TABLE_READ_PROPERTIES`; checking that a table exists (`HEAD`)
requires `TABLE_LIST`.

| The caller is granted | Request | Response |
| --------------------- | ------- | -------- |
| Nothing | Load `sales.orders` | `403 Forbidden` |
| Nothing | Load `sales.invoices` | `403 Forbidden` |
| `TABLE_READ_PROPERTIES` on `sales` | Load `sales.orders` | `200 OK` |
| `TABLE_READ_PROPERTIES` on `sales` | Load `sales.invoices` | `404 Not Found` |
| `TABLE_READ_PROPERTIES` on `sales.orders` only | Load `sales.invoices` | `403 Forbidden` |
| `TABLE_LIST` on `sales` | Check that `sales.invoices` exists | `404 Not Found` |
| `TABLE_LIST` on `sales` | Load `sales.invoices` | `403 Forbidden` |

The last two rows show that the privilege that counts is the one the requested operation requires:
`TABLE_LIST` is enough to check that a table exists, but not to load it.

A table and a view cannot have the same name. A request for a view whose name belongs to a table is
answered with `404 Not Found` if the caller may check that the table exists (`TABLE_LIST`), even if
the caller is not allowed the requested operation, and likewise for a table whose name belongs to a
view (`VIEW_LIST`). Clients such as Spark look up a name as a view and as a table, and rely on that
answer to move on to the other.

Clients look up the metadata table `ns.tbl.snapshots` or the branch `ns.tbl.branch_dev` of table
`ns.tbl` as an entity in namespace `ns.tbl` first, and fall back to table `ns.tbl` on a
`404 Not Found` answer. Such a request is answered with `404 Not Found` if table `ns.tbl` exists
and the caller may check that it does (`TABLE_LIST`), whether or not a namespace `ns.tbl` exists.

Privileges granted through catalog roles apply only within their catalog, so requests to the catalog
API of a catalog that does not exist are answered with `403 Forbidden`, except for listings with
entity-level filtering (see below).

Two settings affect these responses:

- `GET /v1/config` is authorized only if `ENFORCE_CATALOG_CONFIG_AUTHORIZATION` is enabled.
  Otherwise, it answers `404 Not Found` for a warehouse that does not exist.
- With `ENABLE_ENTITY_LEVEL_LIST_FILTERING`, a caller that may not list a namespace gets the
  children it has access to, rather than `403 Forbidden`. For a namespace that does not exist, that
  is an empty list. The same applies to a catalog that does not exist, according to the realm
  setting, since it has no catalog setting of its own.

The same rule applies with an external authorizer, with these differences:

- The OPA authorizer evaluates the request by name, so the policy receives the same input whether or
  not the entity exists.
- The Ranger authorizer evaluates the resource named in the request, so policies match an entity
  that does not exist as they would match it if it existed.

## RBAC example

The following diagram illustrates how RBAC works in Polaris and
includes the following users:

- **Alice:** A service admin who signs up for Polaris. Alice can
    create principals. She can also create catalogs and
    namespaces and configure access control for Polaris resources.

- **Bob:** A data engineer who uses Apache Spark&trade; to
    interact with Polaris.

    - Alice has created a principal for Bob. It has been
        granted the Data_engineer principal role, which in turn has been
        granted the following catalog roles: Catalog contributor and
        Data administrator (for both the Silver and Gold zone catalogs
        in the following diagram).

    - The Catalog contributor role grants permission to create
        namespaces and tables in the Bronze zone catalog.

    - The Data administrator roles grant full administrative rights to
        the Silver zone catalog and Gold zone catalog.

- **Mark:** A data scientist who uses trains models with data managed
    by Polaris.

    - Alice has created a principal for Mark. It has been
        granted the Data_scientist principal role, which in turn has
        been granted the catalog role named Catalog reader.

    - The Catalog reader role grants read-only access for a catalog
        named Gold zone catalog.

![Diagram that shows an example of how RBAC works in Apache Polaris.](/img/rbac-example.svg "Apache Polaris RBAC example")
