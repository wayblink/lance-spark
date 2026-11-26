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
import org.lance.spark.search.LanceSearchQuery.SearchType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LanceSearchQueryTest {

  private static LanceSearchQuery batch(float... flat) {
    java.util.List<java.util.List<Float>> queries = new java.util.ArrayList<>();
    for (int row = 0; row + 2 <= flat.length; row += 2) {
      queries.add(Arrays.asList(flat[row], flat[row + 1]));
    }
    return LanceSearchQuery.builder(SearchType.VECTOR)
        .tableId(Arrays.asList("ns", "table"))
        .namespaceImpl("dir")
        .topK(5)
        .vectors(queries)
        .vectorColumn("vector")
        .build();
  }

  /** A chunk keeps its queries where they are in the batch: nothing is renumbered here. */
  @Test
  void subBatchKeepsTheQueriesOfTheOriginalBatch() {
    LanceSearchQuery original = batch(0f, 0f, 1f, 1f, 2f, 2f, 3f, 3f);

    LanceSearchQuery middle = original.subBatch(1, 2);

    assertEquals(2, middle.getQueryCount());
    assertEquals(2, middle.getVectorDim());
    assertEquals(Arrays.asList(1f, 1f, 2f, 2f), middle.getVectors());
    assertEquals(5, middle.getK(), "k survives the cut");
    assertEquals("vector", middle.getVectorColumn());
    assertEquals("dir", middle.getNamespaceImpl());
    assertEquals(Arrays.asList("ns", "table"), middle.getTableId());
  }

  @Test
  void subBatchOfTheWholeRangeIsTheWholeBatch() {
    LanceSearchQuery original = batch(0f, 0f, 1f, 1f);

    LanceSearchQuery whole = original.subBatch(0, 2);

    assertEquals(2, whole.getQueryCount());
    assertEquals(original.getVectors(), whole.getVectors());
  }

  @Test
  void subBatchRejectsARangeOutsideTheBatch() {
    LanceSearchQuery original = batch(0f, 0f, 1f, 1f);

    assertThrows(IllegalArgumentException.class, () -> original.subBatch(1, 2));
    assertThrows(IllegalArgumentException.class, () -> original.subBatch(-1, 1));
    assertThrows(IllegalArgumentException.class, () -> original.subBatch(0, 0));
  }

  @Test
  void subBatchOfASingleVectorQueryIsAMistake() {
    LanceSearchQuery single =
        LanceSearchQuery.builder(SearchType.VECTOR)
            .tableId(Arrays.asList("ns", "table"))
            .namespaceImpl("dir")
            .vector(Arrays.asList(1.0f, 2.0f))
            .build();

    assertThrows(IllegalStateException.class, () -> single.subBatch(0, 1));
  }

  /** The flat form a chunk is built from has to be exactly `queries x dimension` floats. */
  @Test
  void theFlatBatchBuilderRejectsAWrongNumberOfFloats() {
    LanceSearchQuery.Builder builder =
        LanceSearchQuery.builder(SearchType.VECTOR)
            .tableId(Arrays.asList("ns", "table"))
            .namespaceImpl("dir");

    assertThrows(IllegalArgumentException.class, () -> builder.batch(Arrays.asList(1f, 2f), 2, 2));
    assertThrows(IllegalArgumentException.class, () -> builder.batch(Arrays.asList(1f, 2f), 0, 2));
  }

  @Test
  void toBuilderPreservesEveryVectorQueryField() {
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from("file:///tmp/query.lance");
    LanceSearchQuery original =
        LanceSearchQuery.builder(SearchType.VECTOR)
            .tableId(Arrays.asList("ns", "table"))
            .namespaceImpl("dir")
            .namespaceProperties(Collections.singletonMap("root", "/tmp"))
            .readOptions(readOptions)
            .initialStorageOptions(Collections.singletonMap("allow_http", "true"))
            .outputColumns(Arrays.asList("id", "vector"))
            .topK(17)
            .offset(3)
            .version(41L)
            .filter("id > 2")
            .withRowId(true)
            .vector(Arrays.asList(1.0f, 2.0f))
            .vectorColumn("vector")
            .indexName("item_vec")
            .distanceType("cosine")
            .nprobes(7)
            .ef(31)
            .refineFactor(2)
            .queryParallelism(4)
            .lowerBound(0.1f)
            .upperBound(0.9f)
            .bypassVectorIndex(false)
            .fastSearch(true)
            .prefilter(true)
            .textQuery("hello")
            .searchColumns(Arrays.asList("title", "body"))
            .fullTextQueryJson("{\"match\":{\"column\":\"body\",\"terms\":\"hello\"}}")
            .build();

    LanceSearchQuery copy = original.toBuilder().build();

    // The search type has no accessor, so assert it round-tripped through behavior: only a
    // VECTOR query rejects a missing query_vector.
    assertThrows(IllegalArgumentException.class, () -> original.toBuilder().vector(null).build());
    assertEquals(original.getTableId(), copy.getTableId());
    assertEquals(original.getNamespaceImpl(), copy.getNamespaceImpl());
    assertEquals(original.getNamespaceProperties(), copy.getNamespaceProperties());
    assertSame(original.getReadOptions(), copy.getReadOptions());
    assertEquals(original.getInitialStorageOptions(), copy.getInitialStorageOptions());
    assertEquals(original.getOutputColumns(), copy.getOutputColumns());
    assertEquals(original.getK(), copy.getK());
    assertEquals(original.getOffset(), copy.getOffset());
    assertEquals(original.getVersion(), copy.getVersion());
    assertEquals(original.getFilter(), copy.getFilter());
    assertEquals(original.getWithRowId(), copy.getWithRowId());
    assertEquals(original.getVector(), copy.getVector());
    assertEquals(original.getVectorColumn(), copy.getVectorColumn());
    assertEquals(original.getIndexName(), copy.getIndexName());
    assertEquals(original.getDistanceType(), copy.getDistanceType());
    assertEquals(original.getNprobes(), copy.getNprobes());
    assertEquals(original.getEf(), copy.getEf());
    assertEquals(original.getRefineFactor(), copy.getRefineFactor());
    assertEquals(original.getQueryParallelism(), copy.getQueryParallelism());
    assertEquals(original.getLowerBound(), copy.getLowerBound());
    assertEquals(original.getUpperBound(), copy.getUpperBound());
    assertEquals(original.getBypassVectorIndex(), copy.getBypassVectorIndex());
    assertEquals(original.getFastSearch(), copy.getFastSearch());
    assertEquals(original.getPrefilter(), copy.getPrefilter());
    assertEquals(original.getTextQuery(), copy.getTextQuery());
    assertEquals(original.getSearchColumns(), copy.getSearchColumns());
    assertEquals(original.getFullTextQueryJson(), copy.getFullTextQueryJson());
  }

  @Test
  void rejectsAQueryParallelismBelowTheSentinel() {
    assertThrows(
        IllegalArgumentException.class,
        () -> LanceSearchQuery.builder(SearchType.VECTOR).queryParallelism(-2));
  }

  @Test
  void rejectsBypassVectorIndexWithFastSearch() {
    LanceSearchQuery.Builder builder =
        LanceSearchQuery.builder(SearchType.VECTOR)
            .tableId(Arrays.asList("ns", "table"))
            .namespaceImpl("dir")
            .topK(5)
            .vector(Arrays.asList(1.0f, 2.0f))
            .bypassVectorIndex(true)
            .fastSearch(true);
    IllegalArgumentException error = assertThrows(IllegalArgumentException.class, builder::build);
    assertEquals("bypass_vector_index and fast_search cannot both be true", error.getMessage());
  }

  @Test
  void canonicalizesDistanceTypeAliases() {
    assertEquals("l2", vectorQueryWithDistanceType("euclidean").getDistanceType());
    assertEquals("dot", vectorQueryWithDistanceType("ip").getDistanceType());
    assertEquals("dot", vectorQueryWithDistanceType("inner_product").getDistanceType());
    assertEquals("dot", vectorQueryWithDistanceType("INNER_PRODUCT").getDistanceType());
    assertThrows(IllegalArgumentException.class, () -> vectorQueryWithDistanceType(""));
    assertThrows(IllegalArgumentException.class, () -> vectorQueryWithDistanceType("   "));
    assertThrows(
        IllegalArgumentException.class, () -> vectorQueryWithDistanceType("unsupported_metric"));
  }

  private static LanceSearchQuery vectorQueryWithDistanceType(String distanceType) {
    return LanceSearchQuery.builder(SearchType.VECTOR)
        .tableId(Arrays.asList("ns", "table"))
        .namespaceImpl("dir")
        .vector(Arrays.asList(1.0f, 2.0f))
        .distanceType(distanceType)
        .build();
  }
}
