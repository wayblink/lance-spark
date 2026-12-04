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
import org.apache.spark.SparkExecutorInfo;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maps a distributed-search unit to the executor host that should run it.
 *
 * <p>A later query on the same table version searches the same index segments, so pinning each
 * segment to one host lets that host's index cache hold the segment instead of reloading it on
 * whichever executor the scheduler picked. The preference is advisory: Spark still runs the task
 * elsewhere when the host is busy, and it never changes which rows a task returns.
 */
public final class SegmentAffinity {
  public static final String ENABLED_CONF = "spark.sql.lance.search.vector.affinity.enabled";

  /** The name this switch shipped with; still read, and warned about once per JVM. */
  public static final String LEGACY_ENABLED_CONF =
      "spark.sql.lance.search.segment.affinity.enabled";

  /**
   * On by default, like the full-text path's affinity. Pinning is advisory and never changes which
   * rows a task returns, so the only thing the default trades is a cold segment on the first query
   * against the locality wait a busy preferred host can cost; measured on the 100M table the cache
   * reuse is worth far more than that wait. Set it to {@code false} to leave placement to Spark.
   */
  public static final boolean DEFAULT_ENABLED = true;

  /**
   * Whether planning groups the segments of a host into one task per executor core instead of one
   * task per segment.
   *
   * <p>Affinity alone is advisory: when a host's cores are busy the scheduler runs the task
   * somewhere else and that executor loads the segment cold. Grouping plans exactly one task per
   * core, so every task finds a free slot on the host whose cache should hold its segments and no
   * task has to wait for another wave. It needs {@link #ENABLED_CONF} and a visible executor host;
   * otherwise the segment-per-task plan stays.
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

  /** Whether planning should pin units to hosts. */
  public static boolean enabled(SparkSession spark) {
    return booleanConf(spark, ENABLED_CONF, LEGACY_ENABLED_CONF, DEFAULT_ENABLED);
  }

  /** Whether planning should group a host's segments into one task per executor core. */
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

  /**
   * Hosts of the executors the application currently knows about, sorted and de-duplicated so the
   * mapping does not depend on the order the status tracker reports them. Empty when no executor is
   * visible, which leaves every unit unpreferred.
   */
  public static List<String> executorHosts(SparkContext sparkContext) {
    List<String> reported = new ArrayList<>();
    for (SparkExecutorInfo info : sparkContext.statusTracker().getExecutorInfos()) {
      reported.add(info.host());
    }
    // The status tracker also lists the driver. Its host (`spark.driver.host`, e.g.
    // `<service>.<ns>.svc`) has no executor behind it, so a unit pinned there waits out
    // spark.locality.wait on every query and then reads its segment cold somewhere else.
    String driverHost = sparkContext.getConf().get("spark.driver.host", "");
    return hostsFor(reported, driverHost);
  }

  /** Sorted, de-duplicated executor hosts, with the driver's own host filtered out. */
  static List<String> hostsFor(List<String> reportedHosts, String driverHost) {
    TreeSet<String> hosts = new TreeSet<>();
    for (String host : reportedHosts) {
      if (host == null || host.isEmpty()) {
        continue;
      }
      if (driverHost != null && !driverHost.isEmpty() && driverHost.equals(host)) {
        continue;
      }
      hosts.add(host);
    }
    return Collections.unmodifiableList(new ArrayList<>(hosts));
  }

  /**
   * The one host a unit prefers, or an empty array when there is nothing to prefer. The unit key is
   * the segment UUID, or the fallback fragment id, and {@link String#hashCode()} is specified by
   * Java, so the same key always lands on the same host for the same host list.
   */
  public static String[] preferredHost(String unitKey, List<String> hosts) {
    if (unitKey == null || hosts.isEmpty()) {
      return new String[0];
    }
    return new String[] {hosts.get(Math.floorMod(unitKey.hashCode(), hosts.size()))};
  }
}
