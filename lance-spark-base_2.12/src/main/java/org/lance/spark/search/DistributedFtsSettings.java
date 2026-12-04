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

import org.lance.spark.utils.Utils;

import org.apache.spark.sql.SparkSession;

/** Reads the switches that control how full-text search is planned and cached. */
public final class DistributedFtsSettings {
  public static final String ENABLED_CONF = "spark.sql.lance.search.fts.distributed.enabled";
  public static final boolean DEFAULT_ENABLED = true;

  /**
   * Whether the driver may read and write the corpus statistics sidecar next to the dataset.
   *
   * <p>Disabling it keeps every query on the in-process cache and leaves the dataset untouched,
   * which is the escape hatch for a table the driver must not write to.
   */
  public static final String SIDECAR_ENABLED_CONF =
      "spark.sql.lance.search.fts.stats.sidecar.enabled";

  public static final boolean DEFAULT_SIDECAR_ENABLED = true;

  /**
   * Whether the driver may answer new queries from the version's FTS term table: the one the index
   * build persisted when there is one, otherwise a vocabulary the driver exports once per dataset
   * version.
   *
   * <p>The term table replaces the per-query native statistics scan. Disabling it leaves both the
   * index directory and the sidecar directory untouched and keeps every query on the per-query
   * statistics path, which is the escape hatch for a table or storage where the export must not be
   * written. It requires {@link #SIDECAR_ENABLED_CONF}.
   */
  public static final String VOCABULARY_ENABLED_CONF =
      "spark.sql.lance.search.fts.stats.vocabulary.enabled";

  public static final boolean DEFAULT_VOCABULARY_ENABLED = true;

  /**
   * Whether each FTS segment task prefers the executor host that ran the same segment before.
   *
   * <p>The preference is advisory - Spark still moves a task when the preferred host is busy, and
   * the rows a task returns never depend on where it ran - so it is on by default. A segment
   * searches its own postings, so pinning it to one host lets that host's index cache keep it
   * across queries instead of reloading it wherever the scheduler happened to place the task.
   * {@code false} leaves placement entirely to Spark.
   */
  public static final String AFFINITY_ENABLED_CONF = "spark.sql.lance.search.fts.affinity.enabled";

  public static final boolean DEFAULT_AFFINITY_ENABLED = true;

  /**
   * Whether the driver groups the FTS segments by the host each of them prefers, planning at most
   * one task per executor core instead of one per segment.
   *
   * <p>The driver splits each host's segments into {@code min(spark.executor.cores, segments on the
   * host)} balanced chunks, and each chunk is one task that searches its segments in one native
   * scan. The index then runs in one scheduling wave instead of one per free slot, every task reads
   * the segments its own host already has cached, and the host's cores all stay busy - one task per
   * host would leave all but one core idle. It requires {@link #AFFINITY_ENABLED_CONF}: without a
   * host there is nothing to group by, so planning keeps one task per segment. Off by default,
   * because the best chunking depends on the deployment and should be measured there.
   */
  public static final String SEGMENT_GROUPING_ENABLED_CONF =
      "spark.sql.lance.search.fts.grouping.enabled";

  /** The name this switch shipped with; still read, and warned about once per JVM. */
  public static final String LEGACY_SEGMENT_GROUPING_ENABLED_CONF =
      "spark.sql.lance.search.fts.segment.grouping.enabled";

  public static final boolean DEFAULT_SEGMENT_GROUPING_ENABLED = false;

  /**
   * Whether the distributed full-text scan profiles its own overhead.
   *
   * <p>When on, every segment task measures the dataset open, the scanner creation and the batch
   * fetches, reads the native index cache counters from the scanner, and logs one structured {@code
   * FTS_TASK_METRICS} line per task; the driver additionally logs one {@code FTS_PLAN_METRICS} line
   * with its planning breakdown, and the scan declares the corresponding task metrics. When off
   * (the default) the scan keeps its two segment counters, no time is measured and nothing is
   * logged, so planning and execution are the same as they were before the switch existed.
   */
  public static final String PROFILE_ENABLED_CONF = "spark.sql.lance.search.fts.profile.enabled";

  public static final boolean DEFAULT_PROFILE_ENABLED = false;

  private DistributedFtsSettings() {}

  /** Whether a full-text query should run as one Spark task per FTS index segment. */
  public static boolean enabled() {
    return booleanConf(ENABLED_CONF, DEFAULT_ENABLED);
  }

  /** Whether the corpus statistics may be persisted and reused through the sidecar. */
  public static boolean sidecarEnabled() {
    return booleanConf(SIDECAR_ENABLED_CONF, DEFAULT_SIDECAR_ENABLED);
  }

  /** Whether new queries may be answered from the per-version vocabulary export. */
  public static boolean vocabularyEnabled() {
    return sidecarEnabled() && booleanConf(VOCABULARY_ENABLED_CONF, DEFAULT_VOCABULARY_ENABLED);
  }

  /** Whether a segment task should prefer the host that searched the same segment before. */
  public static boolean affinityEnabled() {
    return booleanConf(AFFINITY_ENABLED_CONF, DEFAULT_AFFINITY_ENABLED);
  }

  /** Whether the driver should plan one task per host instead of one task per FTS segment. */
  public static boolean segmentGroupingEnabled() {
    SparkSession spark = Utils.getActiveOrDefaultSparkSession();
    if (spark == null) {
      return DEFAULT_SEGMENT_GROUPING_ENABLED;
    }
    try {
      return SegmentAffinity.booleanConf(
          spark,
          SEGMENT_GROUPING_ENABLED_CONF,
          LEGACY_SEGMENT_GROUPING_ENABLED_CONF,
          DEFAULT_SEGMENT_GROUPING_ENABLED);
    } catch (RuntimeException e) {
      return DEFAULT_SEGMENT_GROUPING_ENABLED;
    }
  }

  /** Whether the distributed full-text scan measures and logs its own planning/execution cost. */
  public static boolean profileEnabled() {
    return booleanConf(PROFILE_ENABLED_CONF, DEFAULT_PROFILE_ENABLED);
  }

  private static boolean booleanConf(String key, boolean defaultValue) {
    SparkSession spark = Utils.getActiveOrDefaultSparkSession();
    if (spark == null) {
      return defaultValue;
    }
    try {
      return Boolean.parseBoolean(spark.conf().get(key, String.valueOf(defaultValue)).trim());
    } catch (RuntimeException e) {
      return defaultValue;
    }
  }
}
