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

import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.types.StructType;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * One index segment of a distributed full-text search: the task searches only these fragments
 * through {@code ftsSegments}, and scores them with the corpus-wide statistics computed once on the
 * driver so the result matches a scan over the whole index.
 *
 * <p>The read options carry the version the driver planned against, and {@code
 * initialStorageOptions} are the storage options that same open fetched, so the task does not have
 * to resolve either again.
 */
public class LanceDistributedFtsInputPartition implements InputPartition {
  private static final long serialVersionUID = 6609257189277528734L;

  private final StructType schema;
  private final LanceSparkReadOptions readOptions;
  private final Map<String, String> initialStorageOptions;
  private final String fullTextQueryJson;
  private final UUID segmentUuid;
  private final List<Integer> fragmentIds;
  private final byte[] corpusStatistics;
  private final int limit;
  private final List<String> outputColumns;

  public LanceDistributedFtsInputPartition(
      StructType schema,
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      String fullTextQueryJson,
      UUID segmentUuid,
      List<Integer> fragmentIds,
      byte[] corpusStatistics,
      int limit,
      List<String> outputColumns) {
    this.schema = schema;
    this.readOptions = readOptions;
    this.initialStorageOptions = initialStorageOptions;
    this.fullTextQueryJson = fullTextQueryJson;
    this.segmentUuid = segmentUuid;
    this.fragmentIds = fragmentIds;
    this.corpusStatistics = corpusStatistics;
    this.limit = limit;
    this.outputColumns = outputColumns;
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

  public UUID getSegmentUuid() {
    return segmentUuid;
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
}
