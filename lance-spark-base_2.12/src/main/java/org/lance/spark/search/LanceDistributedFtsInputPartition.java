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

import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.internal.DatasetLeaseSettings;

import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * One task of a distributed full-text search: the task searches the fragments of these index
 * segments through {@code ftsSegments}, and scores them with the corpus-wide statistics computed
 * once on the driver so the result matches a scan over the whole index.
 *
 * <p>A partition normally carries one segment. When segment grouping is on it carries one chunk of
 * an executor's segments - capped by its task-slot capacity - and the task searches the chunk in
 * one native scan.
 *
 * <p>The read options carry the version the driver planned against, and {@code
 * initialStorageOptions} are the storage options that same open fetched, so the task does not have
 * to resolve either again. The partition also carries what the task should not decide for itself:
 * the dataset lease settings the driver resolved, and the executor the segments prefer so a later
 * query finds them in that executor's index cache.
 */
public class LanceDistributedFtsInputPartition implements InputPartition {
  private static final long serialVersionUID = 6609257189277528734L;

  private final StructType schema;
  private final LanceSparkReadOptions readOptions;
  private final Map<String, String> initialStorageOptions;
  private final String fullTextQueryJson;
  private final List<UUID> segmentUuids;
  private final List<Integer> fragmentIds;
  private final byte[] corpusStatistics;
  private final int limit;
  private final List<String> outputColumns;
  private final DatasetLeaseSettings leaseSettings;

  /**
   * Executor location these segments prefer, or an empty array when placement is left to the
   * scheduler.
   */
  private final String[] preferredLocations;

  public LanceDistributedFtsInputPartition(
      StructType schema,
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      String fullTextQueryJson,
      List<UUID> segmentUuids,
      List<Integer> fragmentIds,
      byte[] corpusStatistics,
      int limit,
      List<String> outputColumns,
      DatasetLeaseSettings leaseSettings,
      String[] preferredLocations) {
    this.schema = schema;
    this.readOptions = readOptions;
    this.initialStorageOptions = initialStorageOptions;
    this.fullTextQueryJson = fullTextQueryJson;
    this.segmentUuids =
        segmentUuids == null
            ? new ArrayList<>()
            : Collections.unmodifiableList(new ArrayList<>(segmentUuids));
    this.fragmentIds = fragmentIds;
    this.corpusStatistics = corpusStatistics;
    this.limit = limit;
    this.outputColumns = outputColumns;
    this.leaseSettings = leaseSettings;
    this.preferredLocations =
        preferredLocations == null ? new String[0] : preferredLocations.clone();
  }

  /**
   * The same segments, preferring {@code locations}. An empty array leaves placement to the
   * scheduler. Correlating segments to executors happens on the driver, so a task never recomputes
   * it.
   */
  public LanceDistributedFtsInputPartition withPreferredLocations(String[] locations) {
    return new LanceDistributedFtsInputPartition(
        schema,
        readOptions,
        initialStorageOptions,
        fullTextQueryJson,
        segmentUuids,
        fragmentIds,
        corpusStatistics,
        limit,
        outputColumns,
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

  public LanceSparkReadOptions getReadOptions() {
    return readOptions;
  }

  public Map<String, String> getInitialStorageOptions() {
    return initialStorageOptions;
  }

  public String getFullTextQueryJson() {
    return fullTextQueryJson;
  }

  /** The segments this task searches; one unless segment grouping is on. */
  public List<UUID> getSegmentUuids() {
    return segmentUuids;
  }

  public List<Integer> getFragmentIds() {
    return fragmentIds;
  }

  public byte[] getCorpusStatistics() {
    return corpusStatistics;
  }

  public int getLimit() {
    return limit;
  }

  public List<String> getOutputColumns() {
    return outputColumns;
  }

  /** The dataset lease settings this segment task must run with, resolved on the driver. */
  public DatasetLeaseSettings getLeaseSettings() {
    return leaseSettings;
  }
}
