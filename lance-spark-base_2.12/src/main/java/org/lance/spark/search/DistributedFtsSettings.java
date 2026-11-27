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

/** Reads the switch that moves full-text search from {@code queryTable} to Spark tasks. */
public final class DistributedFtsSettings {
  public static final String ENABLED_CONF = "spark.sql.lance.search.fts.distributed.enabled";
  public static final boolean DEFAULT_ENABLED = false;

  private DistributedFtsSettings() {}

  public static boolean enabled() {
    try {
      return Boolean.parseBoolean(
          SparkSession.active().conf().get(ENABLED_CONF, String.valueOf(DEFAULT_ENABLED)).trim());
    } catch (RuntimeException e) {
      return DEFAULT_ENABLED;
    }
  }
}
