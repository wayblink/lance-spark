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

import org.apache.spark.SparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.datasources.v2.LanceSearchExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maps a distributed-search unit to the executor that should run it.
 *
 * <p>A later query on the same table version searches the same index segments, so pinning each
 * segment to one executor lets that executor's index cache hold the segment instead of reloading it
 * on whichever executor the scheduler picked. The preference is advisory: Spark still runs the task
 * elsewhere when the executor is busy, and it never changes which rows a task returns.
 */
public final class SegmentAffinity {
  public static final String ENABLED_CONF = "spark.sql.lance.search.vector.affinity.enabled";

  /** The name this switch shipped with; still read, and warned about once per JVM. */
  public static final String LEGACY_ENABLED_CONF =
      "spark.sql.lance.search.segment.affinity.enabled";

  /** Process-local preference is advisory and can be disabled to leave placement to Spark. */
  public static final boolean DEFAULT_ENABLED = true;

  /**
   * Whether planning groups an executor's segments into one task per available task slot instead of
   * one task per segment.
   *
   * <p>Grouping reduces scheduling overhead by capping tasks at the configured per-executor slot
   * budget. Placement remains advisory: concurrent queries and native scan threading affect actual
   * concurrency, and executor locality targets the cache-owning JVM. Grouping implies affinity but
   * still needs a visible executor; otherwise the segment-per-task plan stays.
   */
  public static final String GROUPING_ENABLED_CONF =
      "spark.sql.lance.search.vector.grouping.enabled";

  /** The name this switch shipped with; still read, and warned about once per JVM. */
  public static final String LEGACY_GROUPING_ENABLED_CONF =
      "spark.sql.lance.search.segment.grouping.enabled";

  public static final boolean DEFAULT_GROUPING_ENABLED = false;

  private static final Logger LOG = LoggerFactory.getLogger(SegmentAffinity.class);

  /** Keys already reported as deprecated, so a hot path logs each one once. */
  private static final Set<String> LEGACY_WARNED = ConcurrentHashMap.newKeySet();

  private SegmentAffinity() {}

  /** Whether planning should prefer executor processes. */
  public static boolean enabled(SparkSession spark) {
    return booleanConf(spark, ENABLED_CONF, LEGACY_ENABLED_CONF, DEFAULT_ENABLED);
  }

  /** Whether planning should group an executor's segments within its task-slot capacity. */
  public static boolean groupingEnabled(SparkSession spark) {
    return booleanConf(
        spark, GROUPING_ENABLED_CONF, LEGACY_GROUPING_ENABLED_CONF, DEFAULT_GROUPING_ENABLED);
  }

  /**
   * Reads a switch under its current name, falling back to the name it shipped with. The vector and
   * full-text families are spelled alike ({@code vector.*} and {@code fts.*}); the older {@code
   * segment.*} keys still work so an existing deployment does not change behaviour on upgrade, but
   * they are warned about once.
   */
  static boolean booleanConf(
      SparkSession spark, String key, String legacyKey, boolean defaultValue) {
    String configured = spark.conf().get(key, null);
    if (configured != null) {
      return Boolean.parseBoolean(configured.trim());
    }
    String legacy = spark.conf().get(legacyKey, null);
    if (legacy != null) {
      if (LEGACY_WARNED.add(legacyKey)) {
        LOG.warn("{} is deprecated; use {} instead", legacyKey, key);
      }
      return Boolean.parseBoolean(legacy.trim());
    }
    return defaultValue;
  }

  /** Live executor identities and task capacities, including colocated executors. */
  public static List<LanceSearchExecutor> executors(SparkContext sparkContext) {
    return LanceSearchExecutor.discover(sparkContext);
  }

  /** The executor-specific soft preference, or none when topology is unavailable. */
  public static String[] preferredExecutor(String unitKey, List<LanceSearchExecutor> executors) {
    LanceSearchExecutor executor = executorFor(unitKey, executors);
    return executor == null ? new String[0] : new String[] {executor.preferredLocation()};
  }

  /**
   * Rendezvous assignment by unit key and executor ID. Host and slot count never affect ownership.
   * Adding an executor only moves units to it; removing one only moves its units. An ID tie uses
   * lexical order, so discovery order never changes the plan.
   */
  public static LanceSearchExecutor executorFor(
      String unitKey, List<LanceSearchExecutor> executors) {
    if (unitKey == null || executors.isEmpty()) {
      return null;
    }
    LanceSearchExecutor winner = null;
    long best = 0L;
    for (LanceSearchExecutor executor : executors) {
      long score = affinityScore(unitKey, executor.executorId());
      int order = Long.compareUnsigned(score, best);
      if (winner == null
          || order > 0
          || (order == 0 && executor.executorId().compareTo(winner.executorId()) < 0)) {
        winner = executor;
        best = score;
      }
    }
    return winner;
  }

  private static long affinityScore(String unitKey, String executorId) {
    // Length-prefix the unit key to separate the two strings without delimiter ambiguity.
    long hash = 0xcbf29ce484222325L;
    for (int shift = 0; shift < Integer.SIZE; shift += Byte.SIZE) {
      hash = (hash ^ ((unitKey.length() >>> shift) & 0xff)) * 0x100000001b3L;
    }
    for (int i = 0; i < unitKey.length(); i++) {
      hash = (hash ^ unitKey.charAt(i)) * 0x100000001b3L;
    }
    for (int i = 0; i < executorId.length(); i++) {
      hash = (hash ^ executorId.charAt(i)) * 0x100000001b3L;
    }
    // Avalanche the FNV state so short, consecutive executor IDs distribute across the full range.
    hash = (hash ^ (hash >>> 33)) * 0xff51afd7ed558ccdL;
    hash = (hash ^ (hash >>> 33)) * 0xc4ceb9fe1a85ec53L;
    return hash ^ (hash >>> 33);
  }
}
