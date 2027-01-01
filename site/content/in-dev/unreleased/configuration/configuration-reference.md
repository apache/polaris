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

## Storage & Credentials

### `polaris.storage`

{{% include-config-section "smallrye-polaris_storage" %}}

### `polaris.storage.cloudflare-r2`

{{% include-config-section "smallrye-polaris_storage_cloudflare_r2" %}}

### `polaris.storage-credential-cache`

{{% include-config-section "smallrye-polaris_storage_credential_cache" %}}

### `polaris.staged-credential-refresh`

{{% include-config-section "smallrye-polaris_staged_credential_refresh" %}}

Initial and renewed staged S3 credentials must expire by the token deadline. AWS STS requires a
minimum session duration of 15 minutes, and Polaris reserves a five-second margin. Vending a fresh
grant therefore requires at least 15 minutes and 5 seconds remaining before the deadline and a
`STORAGE_CREDENTIAL_DURATION_SECONDS` value of at least `900`. With less time remaining, Polaris
can still return a cached grant if it is valid and expires by the deadline.

The cache lifetime (`STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS`) must be shorter than the
credential lifetime. If you set the credential lifetime to `900` seconds, reduce the default
cache lifetime of `1800` seconds to a value below `900`.

When signing staged S3 tokens, set `max-token-lifetime` to at least `PT15M6S`. The extra second
accounts for rounding the deadline down. The token lifetime starts after staged location validation
and before initial STS vending. Allow additional time for vending and for the staged operation
itself.

To configure staged location token signing and encryption, set these properties on every Polaris
replica.

```properties
polaris.staged-credential-refresh.active-key-id=key-a
polaris.staged-credential-refresh.private-key-file=/etc/polaris/staged/key-a.pk8
polaris.staged-credential-refresh.public-key-files.key-a=/etc/polaris/staged/key-a.pub
polaris.staged-credential-refresh.active-encryption-key-id=enc-a
polaris.staged-credential-refresh.encryption-key-files.enc-a=/etc/polaris/staged/enc-a.key
```

Mount the key files read-only. The active key ID must match an entry in `public-key-files`, and
the matching RSA key pair must be at least 2048 bits. The active encryption key ID must match an
entry in `encryption-key-files`. Each AES encryption key file must contain exactly 32 random raw
bytes. Use keys dedicated to staged credential refresh.

Use a rolling deployment to rotate from `key-a` to `key-b`.

1. Add `public-key-files.key-b` on every replica and verify that all serving replicas have both
   public keys before switching the signer.
2. Roll out the new private key and set `active-key-id` to `key-b`. Keep both public keys deployed
   so every replica can verify outstanding tokens signed with either key.
3. Once every replica has stopped signing with `key-a`, wait for the maximum lifetime of tokens
   signed with `key-a` plus five seconds for clock skew. Then remove `public-key-files.key-a` in a
   final rollout. During a rollback, retain the public keys for every signer whose tokens can still
   be valid.

For encryption key rotation, first add `encryption-key-files.enc-b` on every replica. Roll out
`active-encryption-key-id=enc-b` while retaining both encryption keys. After the last replica stops
issuing tokens encrypted with `enc-a`, wait for the same maximum token lifetime and clock skew
before removing `encryption-key-files.enc-a`. Retain the keys needed to decrypt outstanding tokens
during a rollback.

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
