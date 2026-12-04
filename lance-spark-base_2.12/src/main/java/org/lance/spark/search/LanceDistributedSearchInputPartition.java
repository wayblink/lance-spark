/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance.spark.search;

import org.lance.spark.internal.DatasetLeaseSettings;

import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * One unit of a distributed search, run by one Spark task: either a single segment of a vector
 * index, or a single fragment the index does not cover. The two are mutually exclusive by
 * construction - use {@link #forIndexSegment} or {@link #forFragment}.
 *
 * <p>A unit of a batch search also carries the chunk plan the driver resolved, so every task cuts
 * the batch the same way and the per-task counters agree with the plan an {@code EXPLAIN} shows.
 * The task opens the dataset once and runs one native scan per chunk, which keeps the working set
 * bounded without opening the dataset and its index once per chunk.
 */
public class LanceDistributedSearchInputPartition implements InputPartition {
  private static final long serialVersionUID = -70163928476152093L;

  private final StructType schema;
  private final LanceSearchQuery query;
  private final List<Integer> fragmentIds;
  private final List<UUID> indexSegments;
  private final LanceBatchChunkPlan batchChunkPlan;
  private final DatasetLeaseSettings leaseSettings;

  /** Host this unit prefers, or an empty array when placement is left to the scheduler. */
  private final String[] preferredLocations;

  /**
   * The planning scan's tracing id, carried along so an executor log line can be tied back to the
   * driver's planning log for the same scan. It is not part of the unit's identity: units of one
   * scan share it, and it never affects which rows the task returns.
   */
  private final String scanId;

  private LanceDistributedSearchInputPartition(
      StructType schema,
      LanceSearchQuery query,
      List<Integer> fragmentIds,
      List<UUID> indexSegments,
      LanceBatchChunkPlan batchChunkPlan,
      String scanId,
      DatasetLeaseSettings leaseSettings,
      String[] preferredLocations) {
    this.schema = schema;
    this.query = query;
    this.fragmentIds = fragmentIds;
    this.indexSegments = indexSegments;
    this.batchChunkPlan = batchChunkPlan;
    this.scanId = scanId;
    this.leaseSettings = leaseSettings;
    this.preferredLocations =
        preferredLocations == null ? new String[0] : preferredLocations.clone();
  }

  /** An indexed unit: search one segment of a vector index through {@code indexSegments(...)}. */
  public static LanceDistributedSearchInputPartition forIndexSegment(
      StructType schema,
      LanceSearchQuery query,
      UUID segmentUuid,
      LanceBatchChunkPlan batchChunkPlan,
      String scanId,
      DatasetLeaseSettings leaseSettings) {
    return new LanceDistributedSearchInputPartition(
        schema,
        query,
        Collections.emptyList(),
        Collections.singletonList(Objects.requireNonNull(segmentUuid, "segmentUuid")),
        Objects.requireNonNull(batchChunkPlan, "batchChunkPlan"),
        scanId,
        leaseSettings,
        null);
  }

  /**
   * An indexed unit that searches several segments of the same index in one scan: the plan groups
   * the segments assigned to an executor and lets one task search its chunk through {@code
   * indexSegments(...)}, while retaining the executor preference for the segment cache.
   */
  public static LanceDistributedSearchInputPartition forIndexSegments(
      StructType schema,
      LanceSearchQuery query,
      List<UUID> segmentUuids,
      LanceBatchChunkPlan batchChunkPlan,
      String scanId,
      DatasetLeaseSettings leaseSettings) {
    if (segmentUuids == null || segmentUuids.isEmpty()) {
      throw new IllegalArgumentException("an indexed unit needs at least one index segment");
    }
    return new LanceDistributedSearchInputPartition(
        schema,
        query,
        Collections.emptyList(),
        Collections.unmodifiableList(new ArrayList<>(segmentUuids)),
        Objects.requireNonNull(batchChunkPlan, "batchChunkPlan"),
        scanId,
        leaseSettings,
        null);
  }

  /** A fallback unit: flat KNN over one fragment no index segment covers. */
  public static LanceDistributedSearchInputPartition forFragment(
      StructType schema,
      LanceSearchQuery query,
      int fragmentId,
      LanceBatchChunkPlan batchChunkPlan,
      String scanId,
      DatasetLeaseSettings leaseSettings) {
    return new LanceDistributedSearchInputPartition(
        schema,
        query,
        Collections.singletonList(fragmentId),
        Collections.emptyList(),
        Objects.requireNonNull(batchChunkPlan, "batchChunkPlan"),
        scanId,
        leaseSettings,
        null);
  }

  /**
   * The same unit, preferring {@code locations}. An empty array leaves placement to the scheduler.
   * Correlating units to executors happens on the driver, so a task never recomputes it.
   */
  public LanceDistributedSearchInputPartition withPreferredLocations(String[] locations) {
    return new LanceDistributedSearchInputPartition(
        schema,
        query,
        fragmentIds,
        indexSegments,
        batchChunkPlan,
        scanId,
        leaseSettings,
        locations);
  }

  @Override
  public String[] preferredLocations() {
    return preferredLocations.clone();
  }

  public StructType getSchema() {
    return schema;
  }

  public LanceSearchQuery getQuery() {
    return query;
  }

  public List<Integer> getFragmentIds() {
    return fragmentIds;
  }

  public List<UUID> getIndexSegments() {
    return indexSegments;
  }

  /**
   * How this unit cuts a batch into native scans, resolved on the driver. Never null: a
   * single-vector search carries a one-chunk plan that the reader takes as "nothing to cut".
   */
  public LanceBatchChunkPlan getBatchChunkPlan() {
    return batchChunkPlan;
  }

  /** The planning scan's tracing id, for correlating executor logs with the driver's. */
  public String getScanId() {
    return scanId;
  }

  /** The dataset lease settings this unit must run with, resolved on the driver. */
  public DatasetLeaseSettings getLeaseSettings() {
    return leaseSettings;
  }
}
