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

import org.lance.Dataset;
import org.lance.index.IndexDescription;
import org.lance.spark.utils.FieldPathUtils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Shared vector-index selection rules for distributed and namespace search planning. */
final class VectorIndexSelection {
  private static final Logger LOG = LoggerFactory.getLogger(VectorIndexSelection.class);
  private static final ObjectMapper JSON_MAPPER = new ObjectMapper();
  private static final String VECTOR_INDEX_DETAILS = "lance.index.pb.VectorIndexDetails";
  private static final String LEGACY_VECTOR_INDEX_DETAILS = "lance.index.VectorIndexDetails";
  private static final String DISTRIBUTED_ENABLED_CONF =
      "spark.sql.lance.search.distributed.enabled";

  private VectorIndexSelection() {}

  static boolean isVectorIndexTypeUrl(String typeUrl) {
    if (typeUrl == null) {
      return false;
    }
    int separator = typeUrl.lastIndexOf('/');
    if (separator < 0 || separator == typeUrl.length() - 1) {
      return false;
    }
    String detailsType = typeUrl.substring(separator + 1);
    return VECTOR_INDEX_DETAILS.equalsIgnoreCase(detailsType)
        || LEGACY_VECTOR_INDEX_DETAILS.equalsIgnoreCase(detailsType);
  }

  static boolean isVectorIndex(IndexDescription index) {
    return isVectorIndexTypeUrl(index.getTypeUrl());
  }

  /**
   * Selects the only index on {@code column}, optionally narrowing an unnamed selection by metric.
   * When a requested metric has no matching index, the empty result deliberately means exact flat
   * search; callers must make that downgrade visible in their plan/logs. Multiple matching indexes
   * remain ambiguous even when their metrics agree.
   */
  static Optional<IndexDescription> selectIndexOnColumn(
      Dataset dataset,
      List<IndexDescription> indices,
      String column,
      String requestedMetric,
      boolean namespaceExecution) {
    final int columnFieldId;
    try {
      columnFieldId = FieldPathUtils.resolveField(dataset.getLanceSchema(), column).getId();
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Cannot find vector column '" + column + "' in the Lance schema", e);
    }

    List<IndexDescription> matches = new ArrayList<>();
    for (IndexDescription index : indices) {
      if (isVectorIndex(index)
          && index.getFieldIds() != null
          && !index.getFieldIds().isEmpty()
          && index.getFieldIds().get(0) == columnFieldId) {
        matches.add(index);
      }
    }
    if (requestedMetric != null) {
      String normalized = LanceSearchQuery.canonicalizeDistanceType(requestedMetric);
      List<IndexDescription> metricMatches = new ArrayList<>();
      for (IndexDescription index : matches) {
        if (resolveIndexMetric(dataset, index).filter(normalized::equals).isPresent()) {
          metricMatches.add(index);
        }
      }
      if (metricMatches.isEmpty()) {
        LOG.warn(
            "No vector index on column '{}' matches distance_type '{}'; using exact flat search",
            column,
            normalized);
        return Optional.empty();
      }
      matches = metricMatches;
    }
    if (matches.isEmpty()) {
      return Optional.empty();
    }
    if (matches.size() == 1) {
      return Optional.of(matches.get(0));
    }

    List<String> names = new ArrayList<>();
    for (IndexDescription index : matches) {
      names.add(index.getName());
    }
    Collections.sort(names);
    String selectionHint =
        namespaceExecution
            ? "Set "
                + DISTRIBUTED_ENABLED_CONF
                + "=true and specify which index to search with index => '<name>'; the namespace "
                + "queryTable path cannot select an index."
            : "Specify which index to search with index => '<name>'.";
    throw new IllegalArgumentException(
        "Multiple vector indexes exist on column '"
            + column
            + "'"
            + (requestedMetric == null ? "" : " matching distance_type '" + requestedMetric + "'")
            + ": "
            + String.join(", ", names)
            + ". "
            + selectionHint);
  }

  /**
   * The only index on {@code column}, or an empty result when there is none. More than one is
   * ambiguous: neither manifest order nor name order is a safe implicit choice because the indexes
   * can use different metrics and therefore rank the same rows differently.
   */
  static Optional<IndexDescription> requireUnambiguousIndexOnColumn(
      Dataset dataset, List<IndexDescription> indices, String column, boolean namespaceExecution) {
    return selectIndexOnColumn(dataset, indices, column, null, namespaceExecution);
  }

  /** Resolves an index metric from details JSON, falling back to vector index statistics. */
  static Optional<String> resolveIndexMetric(Dataset dataset, IndexDescription description) {
    String details = description.getDetailsJson();
    if (details != null && !details.trim().isEmpty()) {
      try {
        JsonNode metric = JSON_MAPPER.readTree(details).get("metric_type");
        if (metric != null && metric.isTextual()) {
          String normalized = normalizeMetric(metric.asText());
          if (normalized != null) {
            return Optional.of(normalized);
          }
        }
      } catch (Exception e) {
        LOG.warn(
            "Could not parse details for vector index {}: {}",
            description.getName(),
            e.getMessage());
      }
    }

    try {
      Set<String> metrics = indexMetricTypes(dataset.getIndexStatistics(description.getName()));
      if (metrics.size() == 1) {
        return Optional.of(metrics.iterator().next());
      }
    } catch (Exception e) {
      LOG.warn(
          "Could not read statistics for vector index {}: {}",
          description.getName(),
          e.getMessage());
    }
    return Optional.empty();
  }

  static Set<String> indexMetricTypes(Map<String, Object> statistics) {
    Set<String> metrics = new HashSet<>();
    Object indices = statistics.get("indices");
    if (!(indices instanceof Iterable)) {
      return metrics;
    }
    for (Object item : (Iterable<?>) indices) {
      if (!(item instanceof Map)) {
        continue;
      }
      Object metric = ((Map<?, ?>) item).get("metric_type");
      String normalized = metric == null ? null : normalizeMetric(String.valueOf(metric));
      if (normalized != null) {
        metrics.add(normalized);
      }
    }
    return metrics;
  }

  private static String normalizeMetric(String metric) {
    try {
      return LanceSearchQuery.canonicalizeDistanceType(metric);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /** An explicit metric needs a resolved, equal index metric; omission accepts any index. */
  static boolean indexMetricIsUsable(String requested, Optional<String> indexMetric) {
    if (requested == null) {
      return true;
    }
    return indexMetric.isPresent() && requested.equals(indexMetric.get());
  }

  /** Never replace an explicitly requested metric's selected index with a silent flat scan. */
  static void requireCompatibleMetric(
      IndexDescription index,
      String requestedMetric,
      Optional<String> indexMetric,
      boolean fastSearch) {
    if (indexMetricIsUsable(requestedMetric, indexMetric)) {
      return;
    }
    String actualMetric = indexMetric.orElse("an unreadable metric");
    if (fastSearch) {
      throw new IllegalArgumentException(
          "fast_search cannot use vector index '"
              + index.getName()
              + "' with distance_type '"
              + requestedMetric
              + "': the index was built with '"
              + actualMetric
              + "'");
    }
    throw new IllegalArgumentException(
        "Cannot search vector index '"
            + index.getName()
            + "' with distance_type '"
            + requestedMetric
            + "': the index was built with '"
            + actualMetric
            + "'. Omit distance_type to use the index metric, name a matching index with "
            + "index => '<name>', or set bypass_vector_index=true for an exact flat search.");
  }
}
