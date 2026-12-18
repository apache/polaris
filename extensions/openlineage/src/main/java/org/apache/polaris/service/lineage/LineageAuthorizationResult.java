/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.service.lineage;

import io.openlineage.server.OpenLineage;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.polaris.service.lineage.LineageDatasetKey.Role;

/**
 * Per-dataset outcome of the ingest authorization pass for one event, and the event-level decision
 * derived from it: reject the event, ingest it as a no-op, or forward it with omitted datasets
 * removed.
 */
public final class LineageAuthorizationResult {

  /** What the authorization pass decided about one dataset occurrence. */
  public enum Disposition {
    /** Names a Polaris entity, resolved, and the caller holds the required privilege. Kept. */
    AUTHORIZED,

    /**
     * Names no catalog of this server, whether because the event names none or because the catalog
     * it names is not in the realm. Kept without a privilege check of its own — it has no securable
     * to check against, and rides the authorized Polaris entity at the other end of its edge.
     */
    EXTERNAL,

    /**
     * Claims a Polaris entity that does not exist, or names a catalog of this server but no usable
     * table. Dropped from the event; only the count is reported.
     */
    OMITTED,

    /**
     * Names a Polaris entity that exists, but the caller lacks the required privilege on it. The
     * whole event is rejected. This discloses no more than the catalog API, which also answers a
     * missing table with not-found and an existing one the caller may not touch with forbidden.
     */
    UNAUTHORIZED;

    /** Whether a dataset with this disposition may be forwarded to the ingest provider. */
    boolean isRetained() {
      return this == AUTHORIZED || this == EXTERNAL;
    }
  }

  private final Map<LineageDatasetKey, Disposition> dispositions;
  private final boolean eventEnumerable;

  private LineageAuthorizationResult(
      Map<LineageDatasetKey, Disposition> dispositions, boolean eventEnumerable) {
    this.dispositions = Collections.unmodifiableMap(new LinkedHashMap<>(dispositions));
    this.eventEnumerable = eventEnumerable;
  }

  static LineageAuthorizationResult of(Map<LineageDatasetKey, Disposition> dispositions) {
    return new LineageAuthorizationResult(dispositions, true);
  }

  /**
   * The result for an event whose shape could not be enumerated. Nothing about it can be
   * authorized, so nothing about it may be ingested.
   */
  static LineageAuthorizationResult notEnumerable() {
    return new LineageAuthorizationResult(Map.of(), false);
  }

  /** The per-dataset dispositions, in the order the datasets were encountered in the event. */
  public Map<LineageDatasetKey, Disposition> dispositions() {
    return dispositions;
  }

  /** Whether {@code dataset} may be forwarded to the ingest provider. */
  public boolean isRetained(LineageDatasetKey dataset) {
    Disposition disposition = dispositions.get(dataset);
    return disposition != null && disposition.isRetained();
  }

  /**
   * Whether the whole event must be rejected: some dataset named an entity the caller may not use.
   */
  public boolean isRejected() {
    return dispositions.containsValue(Disposition.UNAUTHORIZED);
  }

  /**
   * Whether an event that is not {@link #isRejected() rejected} must be ingested as a no-op:
   * accepted, but with nothing handed to the provider.
   *
   * <p>True when no dataset was authorized but at least one was present (all external, all omitted,
   * or a mix), and true for an event whose shape could not be enumerated.
   *
   * <p>False for an event that referenced no datasets at all. Such an event makes no claim about
   * any Polaris entity — there is no edge to forge — and it is ordinary job-lifecycle traffic that
   * an engine emits before any dataset is known, so silently discarding it would lose real signal
   * for no security gain.
   */
  public boolean isNoOp() {
    return !eventEnumerable
        || (!dispositions.isEmpty() && countDatasetsWith(Disposition.AUTHORIZED) == 0);
  }

  /**
   * Whether at least one dataset was dropped, so the event must be rebuilt before it is forwarded.
   * When false the original event object can be passed through untouched.
   */
  public boolean requiresFiltering() {
    return dispositions.values().stream().anyMatch(disposition -> !disposition.isRetained());
  }

  /** The number of dataset occurrences in this event that were given {@code disposition}. */
  public int countDatasetsWith(Disposition disposition) {
    return (int) dispositions.values().stream().filter(d -> d == disposition).count();
  }

  /**
   * Returns {@code event} with every omitted dataset removed, or {@code event} itself when nothing
   * was omitted.
   *
   * <p>Filtering the event itself, rather than passing the original along with advisory metadata,
   * is what makes the guarantee structural: {@link OpenLineageIngestProvider} is a pluggable SPI,
   * and a provider that ignores every contract Polaris states about what it may persist still
   * cannot write a forged edge, because the omitted dataset is not in the object it was handed.
   *
   * <p>The {@code OpenLineage.*Event} classes are {@code final} but expose public all-args
   * constructors, so an event can be rebuilt field for field. The one field a rebuild cannot carry
   * over is {@code additionalProperties}, which has no public setter; that loss is confined to
   * events that actually had a dataset omitted, since an event with nothing omitted is returned as
   * the very same object.
   *
   * <p>Must not be called for a result that {@link #isNoOp() is a no-op}; such an event is never
   * forwarded at all.
   */
  public OpenLineage.BaseEvent removeOmitted(OpenLineage.BaseEvent event) {
    if (!requiresFiltering()) {
      // Nothing was dropped, so the event already says only what the caller may assert. Returning
      // the original preserves additionalProperties and avoids a pointless copy.
      return event;
    }

    if (event instanceof OpenLineage.RunEvent runEvent) {
      return new OpenLineage.RunEvent(
          runEvent.getEventTime(),
          runEvent.getProducer(),
          runEvent.getSchemaURL(),
          runEvent.getEventType(),
          runEvent.getRun(),
          runEvent.getJob(),
          retain(runEvent.getInputs(), Role.INPUT),
          retain(runEvent.getOutputs(), Role.OUTPUT));
    }

    if (event instanceof OpenLineage.JobEvent jobEvent) {
      return new OpenLineage.JobEvent(
          jobEvent.getEventTime(),
          jobEvent.getProducer(),
          jobEvent.getSchemaURL(),
          jobEvent.getJob(),
          retain(jobEvent.getInputs(), Role.INPUT),
          retain(jobEvent.getOutputs(), Role.OUTPUT));
    }

    if (event instanceof OpenLineage.DatasetEvent) {
      // A DatasetEvent carries exactly one dataset. If it had been dropped nothing would be
      // authorized, so the no-op rule would have short-circuited before reaching here; reaching
      // here means the dataset was retained and there is nothing to remove.
      return event;
    }

    throw new IllegalStateException(
        "Cannot filter lineage event of unenumerable shape: "
            + (event == null ? "null" : event.getClass().getName()));
  }

  /**
   * Keeps only the retained datasets of {@code datasets}, preserving a null list as null so an
   * event that omitted the field is rebuilt having still omitted it.
   */
  private <T extends OpenLineage.Dataset> List<T> retain(List<T> datasets, Role role) {
    if (datasets == null) {
      return null;
    }
    return datasets.stream()
        .filter(dataset -> isRetained(LineageDatasetKey.of(role, dataset)))
        .toList();
  }
}
