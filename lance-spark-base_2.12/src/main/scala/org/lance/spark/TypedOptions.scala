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
package org.lance.spark

import java.util.{HashMap, Locale, Map => JMap, Objects}

import scala.collection.JavaConverters._

/** Typed connector keys share Spark's case-insensitive semantics; storage keys stay untouched. */
object TypedOptions {
  private val aliases = Map(
    "push_down_filters" -> "pushdownfilters",
    "push_down_function_predicates" -> "pushdownfunctionpredicates",
    "top_n_push_down" -> "topn_push_down",
    "full_text_query" -> "fulltextquery",
    "max_rows_per_file" -> "max_row_per_file")

  private val keys = Set(
    "path",
    "pushdownfilters",
    "pushdownfunctionpredicates",
    "block_size",
    "version",
    "branch",
    "tag",
    "index_cache_size",
    "metadata_cache_size",
    "batch_size",
    "use_scalar_index",
    "runtime_filter_max_keys",
    "runtime_filter_max_bytes",
    "topn_push_down",
    "nearest",
    "fulltextquery",
    "ftspredicatepushdown",
    "executor_credential_refresh",
    "arrow_batch_reads",
    "write_mode",
    "max_row_per_file",
    "max_rows_per_group",
    "max_bytes_per_file",
    "file_format_version",
    "use_queued_write_buffer",
    "queue_depth",
    "enable_stable_row_ids",
    "use_large_var_types",
    "max_batch_bytes",
    "blob_pack_file_size_threshold")

  private def canonical(key: String): Option[String] = {
    val lower = key.toLowerCase(Locale.ROOT)
    val resolved = aliases.getOrElse(lower, lower)
    if (keys.contains(resolved)) Some(resolved) else None
  }

  /** Build a lookup map, rejecting ambiguous typed values within this option scope. */
  def lookup(options: JMap[String, String]): JMap[String, String] = {
    val result = new HashMap[String, String]()
    options.asScala.foreach { case (key, value) =>
      canonical(key).foreach { normalized =>
        require(
          !result.containsKey(normalized) || Objects.equals(result.get(normalized), value),
          s"Conflicting values for option $normalized (case-insensitive aliases)")
        result.put(normalized, value)
      }
    }
    result
  }

  /** Merge scopes before lookup so an operation overrides every spelling of a default key. */
  def merge(
      defaults: JMap[String, String],
      overrides: JMap[String, String]): JMap[String, String] = {
    lookup(defaults)
    val overrideKeys = lookup(overrides).keySet().asScala
    val result = new HashMap[String, String](defaults)
    defaults.keySet().asScala.foreach { key =>
      if (canonical(key).exists(overrideKeys.contains)) result.remove(key)
    }
    result.putAll(overrides)
    result
  }
}
