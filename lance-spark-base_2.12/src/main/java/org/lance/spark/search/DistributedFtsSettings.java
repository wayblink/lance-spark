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

import org.apache.spark.sql.SparkSession;

/** Reads the switches that control how full-text search is planned and cached. */
public final class DistributedFtsSettings {
  public static final String ENABLED_CONF = "spark.sql.lance.search.fts.distributed.enabled";
  public static final boolean DEFAULT_ENABLED = false;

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

  private static boolean booleanConf(String key, boolean defaultValue) {
    try {
      return Boolean.parseBoolean(
          SparkSession.active().conf().get(key, String.valueOf(defaultValue)).trim());
    } catch (RuntimeException e) {
      return defaultValue;
    }
  }
}
