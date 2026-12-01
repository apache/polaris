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
linkTitle: Catalog Backend Abstraction
title: A catalog backend abstraction for Apache Polaris
weight: 10
---

**Status: Discussion draft.** Publication records the proposal; it does not establish community agreement or describe delivered functionality.

This proposes a catalog backend abstraction that gives backends ownership of catalog state resolution, dependency validation and publication, while sharing protocol semantics and logical-operation coordination.
Existing entity-manager and metastore implementations would participate behind adapters.
Backends with their own native state model, such as the existing NoSQL persistence, could participate directly without passing through the entity-manager workflow.

The goal is correctness and safety across complete catalog operations, with clearer responsibilities and less duplicated work.
The decision requested is agreement to evaluate this architectural direction against the criteria in section 4, not to adopt it or approve implementation changes; detailed interfaces and delivery slices remain for community discussion.

## 1. The problem: fragmented responsibilities and mandatory execution machinery

The recurring architectural problem is the distance between observing state, deciding an operation is valid, and publishing new state.
A catalog operation can depend on more than the object it changes: its namespace, other tables, authorization and effective storage settings can all matter.
Supported multi-object changes must publish together, and publication must protect the catalog dependencies used to decide that the operation is valid.

Today those responsibilities span REST catalog handling, the Resolver, entity management, the metastore, caches and Iceberg commit logic.
Callers must understand how observations from these layers remain valid and which work must repeat after concurrent changes.
Individual checks remain useful, but their contracts do not clearly assign responsibility for the complete operation.

For example, [#5807](https://github.com/apache/polaris/issues/5807) reports concurrent multi-table commits that each change one table and require the other to remain unchanged, without updating it.
Both commits succeed, although each invalidates the other's requirement; a [follow-up reports reproduction on JDBC/Postgres](https://github.com/apache/polaris/issues/5807#issuecomment-6483615805).
Checking only the objects being written misses these dependencies.
An earlier proposed fix, [#5820](https://github.com/apache/polaris/pull/5820), enrolled requirement-only tables in transaction validation; it was closed in favor of [#5961](https://github.com/apache/polaris/pull/5961), which introduces conditional entity writes with explicit unchanged-entity conditions.
This is a useful correctness fix; this architecture discussion is no reason to delay it.

The execution structure also imposes work that is not intrinsic to catalog semantics:

- **Resolver and cache coupling.** Request handling depends on entity paths, entity/grant versions and cache freshness checks.
  Cache validation is necessary, but its mechanics need not shape the service contract for every backend.
- **Mandatory entity management.** A backend with a different native state model must project it into generic entities and enter the manager/metastore workflow to participate.
  That adds conversions and bookkeeping even where the backend can resolve and publish catalog state directly.
- **Repeated resolution and preparation.** Authorization resolution, table refresh and commit validation obtain state for different purposes.
  Reusing observations safely requires explicit ownership of their freshness and dependencies.
- **Overlapping retry loops.** Service, protocol and persistence code can repeat work with different assumptions about state and external effects.

The proposal addresses this combination of responsibility and coupling.
Improving atomic writes alone does not bring every earlier service observation under their protection; adding another service-level check does not remove the mandatory execution machinery.

## 2. Proposed responsibilities

REST catalog handling would express logical catalog operations through an internal backend interface rather than assemble backend-specific resolution and write sequences.
Reads and listings would also use backend-owned resolution, keeping cache validation and storage-specific lookups behind the same interface.
Public catalog APIs remain unchanged.

**Shared protocol handling** would interpret Iceberg requests, evaluate table requirements and prepare external metadata.
Backends would reuse those semantics.

**Shared operation coordination** would organize preparation and publication and own one bounded logical retry policy.
When a conflict invalidates earlier work, it would refresh the changed state and repeat only the preparation and checks that depend on it; a backend that cannot identify what changed may refresh more broadly.
Safe commit retries inside persistence remain separate; unrelated administrative or background retries are outside this change.

**The catalog backend** would resolve identities, parents and current content, and validate the dependencies required for publication.
It would own its reads, caches, indexes and consistency mechanisms.
Service preflight checks cannot substitute for dependency protection at publication.
Existing JDBC/entity-manager implementations could provide this through adapters; native NoSQL could use its own state and publication mechanisms directly.
The NoSQL metastore already offers a native commit path for multi-entity checks through `SupportsCatalogChangeCommit` ([#5963](https://github.com/apache/polaris/pull/5963)); callers must detect that backend-specific capability, which this interface would replace with a common contract.
Shared semantics would require neither duplicated Iceberg implementations nor one mandatory entity-oriented execution engine.

Shared protocol handling identifies the operation's semantic requirements, including requirements on tables it does not change.
The backend maps each requirement it receives to storage observations and protects them through publication, together with dependencies introduced by its own validation and indexes, or rejects the operation.
This does not make omissions impossible; it places requirement collection in one shared component and protection in one backend obligation, both covered by shared conformance tests.

```mermaid
flowchart TD
    API[Catalog API handling] --> COORD[Shared operation coordination and retries]
    COORD <--> PROTOCOL[Shared protocol semantics and metadata preparation]
    COORD --> AUTH[Authorization integration]
    COORD <--> BACKEND[Catalog backend interface: resolve, validate, publish]
    BACKEND --> ADAPTER[Compatibility adapter]
    ADAPTER --> EXISTING[Existing entity manager and metastore]
    BACKEND --> NATIVE[Native NoSQL execution]
```

*Conceptual responsibilities and implementation choices; arrows do not prescribe call order or imply that an operation uses multiple backends.*

Existing entity managers and metastores stay in place: they move below the catalog backend interface.
Their entities, manifests and caches can remain internal implementation choices.
A native implementation can avoid that path while meeting the same agreed operation guarantees.

Authorization integration must use the resolved targets and relevant context, including before protected external access.
The design must define what changes require refreshed authorization on retry.
An external policy service can change its decision independently of catalog publication; the authorization integration must define how that case is handled.
Today the authorizer consumes Resolver output through `AuthorizationState`; the contract sketch must define who produces authorization inputs once backends own resolution, for example an RBAC adapter over backend-resolved targets, and whether the authorizer SPI changes.

For supported atomic operations, requested catalog changes publish together or none publish, within the operation's defined catalog scope.
Validation must protect relevant dependencies, including requirements on objects that are read but not updated.
If a publication response is lost, the change may already be committed.
Blindly retrying it or deleting its candidate metadata could repeat effects or delete files belonging to a committed table.
The detailed contract must make backend limitations and unsupported operations explicit.
These responsibilities do not imply transactions across catalogs or external systems.

For the check-only example, a JDBC adapter could use conditional entity writes to protect observed versions alongside updates.
A native backend could validate the same requirements against the state it conditionally publishes, refreshing and revalidating if that state changes.
These are illustrative strategies, not claims of backend qualification.

## 3. Location checking illustrates the design

Creating content can involve namespace resolution, authorization, storage settings and overlap checks before catalog publication.
If a concurrent operation changes relevant locations, an earlier successful check cannot by itself justify publication.
An atomic batch must also account for interactions among its own changes.
The historical [overlap-check failure during concurrent sibling deletion](https://github.com/apache/polaris/issues/4407), since fixed, illustrates this concern.

A backend might inspect entities or maintain a dedicated location index.
If the index stores location information separately from catalog entities, both must be updated atomically for operations requiring that guarantee.
Either strategy must protect the state used for validation through publication.
Shared operation handling should not need to orchestrate either storage strategy.
Location checking is an example of the responsibility split, not the proposal's scope or a predetermined milestone.

## 4. Alternatives and tradeoffs

Incrementally improving the existing manager and metastore offers smaller changes and familiar integration paths.
It can fix individual consistency gaps, as the fixes for #5807 illustrate.
The conditional-write primitive in #5961 is extensible without changing the SPI for each new condition kind; its conditions are expressed through entities, and the handler still selects which dependencies to include.

The shared correctness contract needs a vocabulary.
If observations and dependencies are expressed through entity paths, Resolver results and entity versions, every backend must project into that model to participate.
This is where correctness and backend freedom meet: common catalog requirements need not prescribe a common entity execution model.

The [resolution-manifest proposal](https://lists.apache.org/thread/qm60lz3xtnv15swwfb3w6xc1stmflsv3) can record observations and unchanged-entity requirements for conditional publication.
It can provide correct dependency protection and remain useful inside a compatibility adapter.
As proposed, it retains entity paths, Resolver observations and entity versions as the common vocabulary.
It does not by itself remove the entity projection and execution workflow required of native backends.

The [Manager/Primitives experiment](https://github.com/flyingImer/polaris/blob/4a5fef1ce230811597466843ce959340b3b5b5ff/persistence/primitives/README.md) explores storage primitives beneath the existing manager.
Those primitives may also be useful inside a backend, but that boundary alone leaves the manager as the common execution engine.

The catalog backend abstraction is preferred because it addresses both complete-operation responsibility and freedom from mandatory entity-oriented execution.
It is not the only way to implement correct conditional publication.
All alternatives should be tested against the same check-only dependency scenario described above.
Passing establishes dependency protection; the work a backend with its own state model must do to participate is a separate architectural criterion.
If manifest or manager improvements meet both at lower integration and maintenance cost, that strengthens the case for the smaller change.

Performance is secondary to correctness, but repeated reads, conversions and preparation are relevant costs.
Removing unnecessary work is an opportunity; net performance benefits need measurement.

## 5. Transition, maintenance and next steps

Adopting the new operation handling should preserve public APIs and supported behavior without requiring existing deployments to rewrite their data.
Each backend needs an explicit transition plan, including preparation, rolling upgrades and rollback.
Any unavoidable data transformation, deployment restriction or deliberate observable behavior correction requires review before switching.
After its production transition, a backend may evolve its storage under normal project compatibility and upgrade policies.

Affected layers include catalog request handling, shared protocol preparation, retry coordination, authorization integration and persistence adapters.
Internal and extension SPIs may change.
Principal, role and other administrative operations need not all move with catalog content.

The cost includes a new interface and coordinator, adapters, shared conformance tests and temporary coexistence with current paths.
The intended steady state removes duplicate service-owned resolution and commit orchestration while retaining backend-specific implementations where useful.
Production adoption needs parity for the selected route, deployment qualification and explicit criteria for retiring superseded orchestration.
A transition flag without an exit criterion is an ongoing maintenance liability.

The community is asked to agree to evaluate this division of responsibilities against the criteria above: protection of the check-only dependency scenario, the work a backend with its own state model must do to participate (entity projection, Resolver participation, conversions) and the resulting coupling, and overall integration and maintenance cost.
This is not a decision to adopt the architecture or approve implementation changes.
The next step would be a focused contract sketch with before/after responsibility walkthroughs for an existing JDBC route and native NoSQL, for review before any implementation slices.
This proposal does not select a first milestone, approve existing code or establish a production rollout schedule.
