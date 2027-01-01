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
title: Configuration Reference
type: docs
weight: 200
description: "Look up Polaris runtime properties and their defaults. Changes do not require rebuilding Polaris."
---

## Table of Contents

- [Features & Behavior](#features--behavior)
- [Authentication & Authorization](#authentication--authorization)
- [Storage & Credentials](#storage--credentials)
- [Persistence](#persistence)
- [Events](#events)
- [Operational](#operational)
- [Other](#other)

## Features & Behavior

### How the effective value of a feature is determined

For a given catalog, the value of a feature is resolved in this order, and the first value that is
set wins:

1. The catalog property, for features that have one. It is listed as `Catalog Config` in the feature's
   description, for example `polaris.config.allow.unstructured.table.location`. A deprecated catalog
   property, if the feature has one, is only used when the current one is not set.
2. The realm override
   `polaris.features.realm-overrides."<realm>".overrides."<FEATURE>"`.
3. The feature `polaris.features."<FEATURE>"`, which applies to all realms.
4. The default value of the feature.

Changing or removing a value at any level changes the effective value for every catalog that does not
set a value at a higher level.

### `polaris.features`

{{% include-config-section "flags-polaris_features" %}}

## Authentication & Authorization

### `polaris.authentication`

{{% include-config-section "smallrye-polaris_authentication" %}}

### `polaris.authorization`

{{% include-config-section "smallrye-polaris_authorization" %}}

### `polaris.authorization.opa`

{{% include-config-section "smallrye-polaris_authorization_opa" %}}

### `polaris.oidc`

{{% include-config-section "smallrye-polaris_oidc" %}}

### `polaris.service-identity`

{{% include-config-section "smallrye-polaris_service_identity" %}}

### `polaris.token-signing`

{{% include-config-section "smallrye-polaris_token_signing" %}}

Polaris starts with no key sets by default. Defining a set loads and validates the keys at startup.
No feature uses these key sets yet. The authentication token broker and GCS attribution keys remain
unchanged.

Use a separate set for each purpose and choose key IDs that are unique across all sets. This lets
you distinguish old and new keys when migrating a feature to a different key type.

The PEM provider uses RS256 and requires RSA keys of at least 3072 bits. This example signs with
`v2` and verifies signatures from both `v1` and `v2`.

```properties
polaris.token-signing.key-sets.example.type=pem
polaris.token-signing.key-sets.example.pem.active-key-id=v2
polaris.token-signing.key-sets.example.pem.private-key-file=/keys/example-v2.pem
polaris.token-signing.key-sets.example.pem.public-key-files.v1=/keys/example-v1.pub
```

Use one key per file. The private key must have a `BEGIN PRIVATE KEY` header and each public key a
`BEGIN PUBLIC KEY` header. Key IDs are case-sensitive. Quote IDs containing dots in property names,
for example `public-key-files."keys/v2.1"`.

If you omit the active public key, Polaris derives it from the private key at startup. If the
private key lacks the public exponent, supply the matching public key in `public-key-files` under
the active key ID. An empty set or a mismatched pair prevents startup.

For verification only, configure public keys and omit both `active-key-id` and `private-key-file`.

Polaris reads PEM files once per startup. Rotate from `v1` to `v2` in three rolling restarts.

1. Configure the public keys for both `v1` and `v2` on every verifier, even if Polaris currently
   derives the `v1` public key.
2. Switch the signing replicas to the new private key and set `active-key-id` to `v2`.
3. Keep the old public key until all tokens issued by the last `v1` signer have expired, including
   any clock skew allowance. Then remove it from the verifiers.

## Storage & Credentials

### `polaris.storage`

{{% include-config-section "smallrye-polaris_storage" %}}

### `polaris.storage.cloudflare-r2`

{{% include-config-section "smallrye-polaris_storage_cloudflare_r2" %}}

### `polaris.storage-credential-cache`

{{% include-config-section "smallrye-polaris_storage_credential_cache" %}}

### `polaris.credential-manager`

{{% include-config-section "smallrye-polaris_credential_manager" %}}

### `polaris.secrets-manager`

{{% include-config-section "smallrye-polaris_secrets_manager" %}}

### `polaris.file-io`

{{% include-config-section "smallrye-polaris_file_io" %}}

## Persistence

### `polaris.persistence`

{{% include-config-section "smallrye-polaris_persistence" %}}

### `polaris.persistence.cache`

{{% include-config-section "smallrye-polaris_persistence_cache" %}}

### `polaris.persistence.distributed-cache-invalidations`

{{% include-config-section "smallrye-polaris_persistence_distributed_cache_invalidations" %}}

### `polaris.persistence.nosql`

{{% include-config-section "smallrye-polaris_persistence_nosql" %}}

### `polaris.persistence.nosql.maintenance`

{{% include-config-section "smallrye-polaris_persistence_nosql_maintenance" %}}

### `polaris.persistence.nosql.maintenance.catalog`

{{% include-config-section "smallrye-polaris_persistence_nosql_maintenance_catalog" %}}

### `polaris.persistence.nosql.mongodb`

{{% include-config-section "smallrye-polaris_persistence_nosql_mongodb" %}}

### `polaris.persistence.nosql.dynamodb`

{{% include-config-section "smallrye-polaris_persistence_nosql_dynamodb" %}}

### `polaris.persistence.relational.jdbc`

{{% include-config-section "smallrye-polaris_persistence_relational_jdbc" %}}

## Events

### `polaris.event-listener`

{{% include-config-section "smallrye-polaris_event_listener" %}}

### `polaris.event-listener.persistence-in-memory-buffer`

{{% include-config-section "smallrye-polaris_event_listener_persistence_in_memory_buffer" %}}

### `polaris.event-listener.aws-cloudwatch`

{{% include-config-section "smallrye-polaris_event_listener_aws_cloudwatch" %}}

### `polaris.event-listener.kafka`

{{% include-config-section "smallrye-polaris_event_listener_kafka" %}}

### `polaris.event-listener.webhook`

{{% include-config-section "smallrye-polaris_event_listener_webhook" %}}

The webhook URL and HTTP timeouts are Quarkus REST client keys (timeouts are milliseconds):

```properties
quarkus.rest-client.polaris-webhook.url=https://example.com/polaris-events
quarkus.rest-client.polaris-webhook.connect-timeout=10000
quarkus.rest-client.polaris-webhook.read-timeout=10000
```

The webhook listener delivers each (sanitized) event as an HTTP POST with a JSON body shaped after
the CloudEvents envelope (no CloudEvents SDK required):

```json
{
  "specversion": "1.0",
  "id": "11111111-2222-3333-4444-555555555555",
  "type": "org.apache.polaris.after_refresh_table",
  "source": "org.apache.polaris",
  "time": "2026-01-15T12:00:00Z",
  "datacontenttype": "application/json",
  "data": {
    "event_type": "AFTER_REFRESH_TABLE",
    "event_id": "11111111-2222-3333-4444-555555555555",
    "timestamp": "2026-01-15T12:00:00Z",
    "catalog_name": "test_catalog",
    "table_identifier": ["ns", "tbl"],
    "realm_id": "my-realm",
    "principal": "alice",
    "activated_roles": ["role1", "role2"],
    "request_id": "d3b0..."
  }
}
```

The body is the shared CloudEvents mapper envelope: context fields at the top, Kafka-parity
Polaris fields in `data`. `time` is the original event time from Polaris event metadata
(RFC 3339). `id` is stable for the event and can be used by receivers to detect retry
duplicates. Fields in `data` are omitted when not applicable. Each request carries
`Polaris-Event` with the Polaris event type. When `polaris.event-listener.webhook.secret` is set, a `Polaris-Signature-256`
header contains `sha256=` followed by the hex-encoded HMAC-SHA256 of the raw request body.

Delivery is **best-effort**. `onEvent` POSTs on the shared event-listener executor. Transient
failures (network errors, 408/425/429/5xx) retry immediately in that call via SmallRye Fault
Tolerance (two extra attempts, 1s delay with jitter and exponential backoff, 60s max delay).
Permanent 4xx responses are not retried. `Retry-After` is not honored. In-flight work is in-memory only and lost on restart.
This is **not** a durable spool; enabling `persistence-in-memory-buffer` does not replay webhook
deliveries. Deployments that need durable, replayable delivery should instead consume Polaris
events from Kafka and run their own webhook processor with endpoint-specific retry and dead-letter
handling. By default only HTTPS endpoints are accepted (`require-https=true`). Redirects are not
followed. Metrics include `polaris.event.webhook.deliveries`, `drops`, and `delivery` latency.
Retry counts are SmallRye Fault Tolerance meters `ft.retry.retries.total` and
`ft.invocations.total`.

### `opentelemetry` event listener

Set `polaris.event-listener.types=opentelemetry` to emit Polaris events as OpenTelemetry log
records.

OpenTelemetry is disabled by default in Polaris because there is no collector endpoint that works
for all deployments. To export these log records, enable the OpenTelemetry SDK, enable
OpenTelemetry logs, and configure an OTLP collector endpoint:

```properties
polaris.event-listener.types=opentelemetry
quarkus.otel.sdk.disabled=false
quarkus.otel.logs.enabled=true
quarkus.otel.exporter.otlp.endpoint=http://otlp-collector:4317
```

See the [Telemetry]({{% ref "../telemetry" %}}) documentation for additional OpenTelemetry
configuration details.

## Operational

### `polaris.tasks`

{{% include-config-section "smallrye-polaris_tasks" %}}

### `polaris.async`

{{% include-config-section "smallrye-polaris_async" %}}

### `polaris.rate-limiter.filter`

{{% include-config-section "smallrye-polaris_rate_limiter_filter" %}}

### `polaris.rate-limiter.token-bucket`

{{% include-config-section "smallrye-polaris_rate_limiter_token_bucket" %}}

### `polaris.metrics`

{{% include-config-section "smallrye-polaris_metrics" %}}

### `polaris.iceberg-metrics.reporting`

{{% include-config-section "smallrye-polaris_iceberg_metrics_reporting" %}}

### `polaris.log`

{{% include-config-section "smallrye-polaris_log" %}}

### `polaris.readiness`

{{% include-config-section "smallrye-polaris_readiness" %}}

### `polaris.node`

{{% include-config-section "smallrye-polaris_node" %}}

## Other

### `polaris.realm-context`

{{% include-config-section "smallrye-polaris_realm_context" %}}

### `polaris.idempotency`

{{% include-config-section "smallrye-polaris_idempotency" %}}
