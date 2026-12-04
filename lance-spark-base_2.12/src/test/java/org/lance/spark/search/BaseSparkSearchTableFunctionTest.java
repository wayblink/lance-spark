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

import org.lance.ipc.ScanOptions;
import org.lance.spark.LanceDataset;
import org.lance.spark.utils.Utils;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import scala.collection.JavaConverters;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public abstract class BaseSparkSearchTableFunctionTest {
  private static final String CATALOG_NAME = "lance_search";
  private SparkSession spark;

  @TempDir Path tempDir;

  @BeforeEach
  void setup() {
    spark =
        SparkSession.builder()
            .appName("lance-search-table-function-test")
            .master("local[2]")
            .config(
                "spark.sql.catalog." + CATALOG_NAME, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.catalog." + CATALOG_NAME + ".impl", "dir")
            .config("spark.sql.catalog." + CATALOG_NAME + ".root", tempDir.toString())
            .getOrCreate();
    spark.sql("CREATE NAMESPACE " + CATALOG_NAME + ".default");
  }

  @AfterEach
  void tearDown() throws IOException {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void testVectorSearchTableFunction() {
    String fullName = createVectorTable();

    Dataset<Row> result =
        spark.sql(
            "SELECT id, _distance FROM VECTOR_SEARCH('"
                + fullName
                + "', array(0.0, 0.0, 0.0, 0.0), 2) ORDER BY _distance, id");

    List<Row> rows = result.collectAsList();
    assertEquals(2, rows.size());
    assertEquals(0, rows.get(0).getInt(0));
    assertEquals(1, rows.get(1).getInt(0));
    assertEquals(0.0f, rows.get(0).getFloat(1), 0.001f);
    assertTrue(rows.get(1).getFloat(1) > rows.get(0).getFloat(1));
  }

  @Test
  @Disabled(
      "SEARCH takes queryTable's structuredQuery branch (fullTextQueryJson), which lance-core"
          + " dir.rs does not yet honor; the stringQuery branch used by HYBRID_SEARCH on the same"
          + " queryTable path works. Re-enable after the lance-core bump adds structured support.")
  public void testSearchTableFunction() {
    String fullName = createFtsTable();

    Dataset<Row> result =
        spark.sql(
            "SELECT id, body, _score FROM SEARCH('" + fullName + "', 'lance', 10) ORDER BY id");

    List<Row> rows = result.collectAsList();
    List<Integer> ids = rows.stream().map(row -> row.getInt(0)).collect(Collectors.toList());
    assertEquals(java.util.Arrays.asList(1, 3), ids);
    assertTrue(rows.get(0).getString(1).contains("lance"));
    assertTrue(rows.get(0).getFloat(2) > 0.0f);
  }

  @Test
  public void testVectorSearchProjectionWithoutDistanceColumn() {
    String fullName = createVectorTable();

    // `_distance` is ranking state rather than a column the caller must select: a projection that
    // omits it still returns the same top-k, and the native scan is asked for `id` only.
    List<Integer> baselineIds =
        idsOf(
            spark.sql(
                "SELECT id, vector, _distance FROM VECTOR_SEARCH('"
                    + fullName
                    + "', array(0.0, 0.0, 0.0, 0.0), 2) ORDER BY _distance, id"));
    List<Integer> projectedIds =
        idsOf(
            spark.sql(
                "SELECT id FROM VECTOR_SEARCH('" + fullName + "', array(0.0, 0.0, 0.0, 0.0), 2)"));

    assertEquals(Arrays.asList(0, 1), baselineIds);
    Collections.sort(projectedIds);
    assertEquals(baselineIds, projectedIds);
  }

  @Test
  public void testVectorSearchOffsetReturnsRequestedCount() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String fullName = createVectorTable();

    List<Row> rows =
        spark
            .sql(
                "SELECT id, _distance FROM VECTOR_SEARCH("
                    + "table => '"
                    + fullName
                    + "', "
                    + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                    + "columns => array('id'), "
                    + "num_results => 1, "
                    + "offset => 1) ORDER BY _distance, id")
            .collectAsList();

    assertEquals(1, rows.size());
    assertEquals(1, rows.get(0).getInt(0));
  }

  @Test
  public void testVectorSearchVersionUsesVersionedSchema() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String fullName = createVectorTable();

    spark.sql(
        "CREATE TEMPORARY VIEW version_schema_view AS "
            + "SELECT _rowaddr, _fragid, concat('extra_', id) AS extra FROM "
            + fullName);
    spark.sql("ALTER TABLE " + fullName + " ADD COLUMNS extra FROM version_schema_view");

    Dataset<Row> result =
        spark.sql(
            "SELECT * FROM VECTOR_SEARCH("
                + "table => '"
                + fullName
                + "', "
                + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                + "num_results => 1, "
                + "version => 2)");

    assertEquals(
        java.util.Arrays.asList("id", "vector", "_distance"),
        java.util.Arrays.asList(result.columns()));
    List<Row> rows = result.collectAsList();
    assertEquals(1, rows.size());
    assertEquals(0, rows.get(0).getInt(0));
  }

  @Test
  public void distributedHybridMatchesExactSearchAndSurvivesProjection() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    String from =
        " FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), candidates => 3, k => 3, "
            + "bypass_vector_index => true, with_row_id => true)";
    String query = "SELECT *" + from + " ORDER BY _relevance_score DESC, _rowid";
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "true");
    Dataset<Row> distributed = spark.sql(query);
    String plan = distributed.queryExecution().executedPlan().toString();
    assertTrue(plan.contains("LanceDistributedSearchScan"), plan);
    assertTrue(plan.contains("LanceDistributedFtsScan"), plan);
    assertTrue(plan.contains("LanceHybridRrf"), plan);
    assertTrue(plan.contains("LanceFetchPayload"), plan);
    assertTrue(plan.contains("fetchTasks=1"), plan);
    assertEquals(baseline, distributed.collectAsList());
    String narrowFrom = from.replace("candidates => 3", "columns => array('id'), candidates => 3");
    Dataset<Row> narrow = spark.sql("SELECT id" + narrowFrom + " ORDER BY id");
    assertFalse(narrow.queryExecution().executedPlan().toString().contains("LanceFetchPayload"));
    assertEquals(Arrays.asList(1, 2, 3), idsOf(narrow));
    assertEquals(3L, spark.sql("SELECT count(*)" + from).first().getLong(0));
    assertEquals(Arrays.asList(1, 2, 3), idsOf(spark.sql("SELECT id" + from + " ORDER BY id")));
    assertEquals(
        baseline.get(0).getFloat(5),
        spark
            .sql("SELECT _relevance_score AS relevance" + from + " ORDER BY relevance DESC LIMIT 1")
            .first()
            .getFloat(0));
  }

  @Test
  public void hybridWithoutCarriedPayloadKeepsTheNativeVectorProjectionNarrow() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    spark.conf().set("spark.sql.adaptive.enabled", "false");
    Dataset<Row> result =
        spark.sql(
            "SELECT body FROM HYBRID_SEARCH(table => '"
                + table
                + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
                + "search_columns => array('body'), columns => array('body'), "
                + "candidates => 3, k => 2, bypass_vector_index => true)");
    int vectorScans = 0;
    for (SparkPlan leaf :
        JavaConverters.seqAsJavaList(result.queryExecution().executedPlan().collectLeaves())) {
      if (leaf instanceof BatchScanExec
          && ((BatchScanExec) leaf).scan() instanceof LanceDistributedSearchScan) {
        vectorScans++;
        LanceDistributedSearchScan scan =
            (LanceDistributedSearchScan) ((BatchScanExec) leaf).scan();
        InputPartition[] partitions = scan.planInputPartitions();
        assertTrue(partitions.length > 0);
        for (InputPartition partition : partitions) {
          ScanOptions options =
              LanceDistributedSearchColumnarPartitionReader.buildScanOptions(
                  (LanceDistributedSearchInputPartition) partition);
          assertEquals(
              Collections.singletonList("_distance"),
              options.getColumns().orElse(Collections.emptyList()),
              "an empty native projection reads all payload columns before the deferred fetch");
          assertTrue(options.isWithRowId());
        }
      }
    }
    assertEquals(1, vectorScans);
    assertEquals(2, result.collectAsList().size());
  }

  @Test
  public void hybridCarriesIdentifierStringsAndFetchesOnlyWideColumns() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = fullTableName("hybrid_string_payload");
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, uniq_id STRING, body STRING, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='8')");
    spark.sql(
        "INSERT INTO "
            + table
            + " VALUES (1,'u1','lance vector',array_repeat(0.0,8)), "
            + "(2,'u2','lance text',array_repeat(1.0,8)), "
            + "(3,'u3','other',array_repeat(2.0,8))");
    createFtsIndex(table);
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX hybrid_vec USING ivf_rq (vector) WITH "
            + "(metric='l2', num_partitions=1, num_bits=1, num_segments=1)");
    String narrow =
        "SELECT uniq_id FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), columns => array('uniq_id'), "
            + "k => 2, candidates => 2, index => 'hybrid_vec')";
    Dataset<Row> narrowResult = spark.sql(narrow);
    assertTrue(
        narrowResult.queryExecution().executedPlan().toString().contains("LanceFetchPayload"));
    assertEquals(2, narrowResult.collectAsList().size());

    spark.conf().set("spark.sql.lance.search.hybrid.payload.carry.strings", "true");
    Dataset<Row> carried = spark.sql(narrow);
    assertFalse(carried.queryExecution().executedPlan().toString().contains("LanceFetchPayload"));
    assertEquals(2, carried.collectAsList().size());

    String mixedCall =
        "SELECT id, uniq_id, body FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), columns => array('id','uniq_id','body'), "
            + "k => 2, candidates => 2";
    String order = ") ORDER BY _relevance_score DESC, id";
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "false");
    List<Row> baseline = spark.sql(mixedCall + order).collectAsList();
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "true");
    Dataset<Row> distributed = spark.sql(mixedCall + ", index => 'hybrid_vec'" + order);
    String plan = distributed.queryExecution().executedPlan().toString();
    assertTrue(plan.contains("LanceFetchPayload"), plan);
    assertEquals(baseline, distributed.collectAsList());
  }

  @Test
  public void distributedHybridMatchesNamespaceAcrossRealIndexSegments() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = fullTableName("hybrid_multi_segment");
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='8')");
    for (int fragment = 0; fragment < 3; fragment++) {
      int base = fragment * 3;
      spark.sql(
          "INSERT INTO "
              + table
              // Distinct term frequencies keep every BM25 score unique: with all nine rows tied,
              // each plan is free to pick a different two and the row-by-row comparison would be
              // checking an arbitrary tie-break rather than the index segment handling.
              + " SELECT /*+ COALESCE(1) */ * FROM VALUES "
              + "("
              + base
              + ", '"
              + repeated("alpha", 3 * base + 1)
              + " beta', "
              + "array_repeat(CAST("
              + base
              + " AS FLOAT),8)), "
              + "("
              + (base + 1)
              + ", '"
              + repeated("alpha", 3 * base + 2)
              + " beta', "
              + "array_repeat(CAST("
              + (base + 1)
              + " AS FLOAT),8)), "
              + "("
              + (base + 2)
              + ", '"
              + repeated("alpha", 3 * base + 3)
              + " beta', "
              + "array_repeat(CAST("
              + (base + 2)
              + " AS FLOAT),8)) "
              + "AS t(id,body,vector)");
    }
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX body_fts USING fts (body) WITH ("
            + "base_tokenizer='simple', language='English', max_token_length=40, lower_case=true, "
            + "stem=false, remove_stop_words=false, ascii_folding=false, with_position=true, "
            + "num_segments=2)");
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX hybrid_vec USING ivf_rq (vector) WITH "
            + "(metric='l2', num_partitions=1, num_bits=1, num_segments=2)");
    List<Row> indexes = spark.sql("SHOW INDEXES IN " + table).collectAsList();
    assertTrue(
        indexes.stream()
            .anyMatch(row -> row.getString(0).equals("body_fts") && segmentsOf(row) >= 2));
    assertTrue(
        indexes.stream()
            .anyMatch(row -> row.getString(0).equals("hybrid_vec") && segmentsOf(row) >= 2));

    String call =
        "SELECT id, _distance, _score, _relevance_score, _rowid FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0), query => 'alpha beta', "
            + "search_columns => array('body'), columns => array('id'), "
            + "k => 2, candidates => 2, with_row_id => true";
    String order = ") ORDER BY _relevance_score DESC, _rowid";
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "false");
    List<Row> baseline = spark.sql(call + order).collectAsList();
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "true");
    Dataset<Row> distributed = spark.sql(call + ", index => 'hybrid_vec'" + order);
    String plan = distributed.queryExecution().executedPlan().toString();
    assertTrue(plan.contains("LanceDistributedSearchScan"), plan);
    assertTrue(plan.contains("LanceDistributedFtsScan"), plan);
    assertTrue(plan.contains("LanceHybridRrf"), plan);
    assertEquals(baseline, distributed.collectAsList());
    // Grouping implies affinity on both branches and still preserves the global RRF result.
    spark.conf().set(SegmentAffinity.ENABLED_CONF, "false");
    spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "false");
    spark.conf().set(SegmentAffinity.GROUPING_ENABLED_CONF, "true");
    spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "true");
    Dataset<Row> grouped = spark.sql(call + ", index => 'hybrid_vec'" + order);
    assertEquals(baseline, grouped.collectAsList());
  }

  @Test
  public void distributedHybridUsesTheSnapshotBeforeAConcurrentDelete() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    String query =
        "SELECT id, body, _distance, _score, _relevance_score, _rowid "
            + "FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), k => 3, with_row_id => true) "
            + "ORDER BY _relevance_score DESC, _rowid";
    List<Row> expected = spark.sql(query).collectAsList();
    Dataset<Row> planned = spark.sql(query);
    planned.queryExecution().analyzed();
    spark.sql("DELETE FROM " + table + " WHERE id = 1");
    assertTrue(planned.queryExecution().executedPlan().toString().contains("LanceHybridRrf"));
    assertEquals(expected, planned.collectAsList());
  }

  @Test
  public void distributedHybridHandlesEmptySidesAndOffset() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    for (boolean emptyVector : new boolean[] {false, true}) {
      for (boolean emptyText : new boolean[] {false, true}) {
        String query =
            "SELECT id, _distance, _score FROM HYBRID_SEARCH(table => '"
                + table
                + "', query_vector => array(0.0,0.0,0.0,0.0), query => '"
                + (emptyText ? "unmatchedtoken" : "lance")
                + "', search_columns => array('body'), "
                + "columns => array('id'), k => 2, offset => 1"
                + (emptyVector ? ", lower_bound => 1000000.0" : "")
                // The hybrid order is only defined by _relevance_score; without this the row order
                // is whatever the plan produces, and the assertion would be checking nothing.
                + ") ORDER BY _relevance_score DESC, id";
        Dataset<Row> result = spark.sql(query);
        assertTrue(result.queryExecution().executedPlan().toString().contains("LanceHybridRrf"));
        List<Row> rows = result.collectAsList();
        List<Integer> expected =
            emptyVector
                ? (emptyText ? Collections.emptyList() : Collections.singletonList(3))
                : (emptyText ? Arrays.asList(2, 3) : Arrays.asList(3, 2));
        assertEquals(expected, rows.stream().map(r -> r.getInt(0)).collect(Collectors.toList()));
        for (Row row : rows) {
          assertEquals(emptyVector, row.isNullAt(1));
          if (emptyText) assertTrue(row.isNullAt(2));
        }
      }
    }
  }

  @Test
  public void hybridIndexAliasesValidateBeforeSearching() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = fullTableName("hybrid_index");
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='8')");
    spark.sql(
        "INSERT INTO "
            + table
            + " SELECT id, body, array_repeat(CAST(id AS FLOAT),8) FROM VALUES "
            + "(1,'lance vector search'), (2,'spark connector'), (3,'lance full text search') AS t(id,body)");
    createFtsIndex(table);
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX hybrid_vec USING ivf_rq (vector) "
            + "WITH (metric='l2', num_partitions=1, num_bits=1, num_segments=1)");
    String call =
        "SELECT id FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), columns => array('id'), k => 2";
    List<Row> expected = spark.sql(call + ", index => 'hybrid_vec')").collectAsList();
    assertEquals(expected, spark.sql(call + ", index_name => 'hybrid_vec')").collectAsList());
    String[][] invalid = {
      {", index => 'missing_hybrid_index'", "does not exist"},
      {", index => 'hybrid_vec', distance_type => 'cosine'", "built with"},
      {", index => 'hybrid_vec', vector_column => 'body'", "does not match"},
      {", index => 'hybrid_vec', index_name => 'hybrid_vec'", "index_name"}
    };
    for (String[] item : invalid) {
      Exception error = assertThrows(Exception.class, () -> spark.sql(call + item[0] + ")"));
      assertTrue(error.toString().contains(item[1]), error.toString());
    }
    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    Exception failure =
        assertThrows(Exception.class, () -> spark.sql(call + ", index => 'hybrid_vec')"));
    assertTrue(failure.toString().contains("cannot fall back"), failure.toString());
  }

  @Test
  public void hybridRejectsNonFiniteRrfConstantAtPlanning() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    String call =
        "SELECT id FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), columns => array('id'), k => 2, rrf_k => ";
    for (String value : Arrays.asList("CAST('NaN' AS FLOAT)", "CAST('Infinity' AS FLOAT)")) {
      Exception error = assertThrows(Exception.class, () -> spark.sql(call + value + ")"));
      assertTrue(error.toString().contains("finite and positive"), error.toString());
    }
  }

  @Test
  public void hybridFallbackExplainsDisabledSidesAndUnsupportedShapes() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    String call =
        "SELECT id FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), columns => array('id'), k => 2";
    for (String setting :
        Arrays.asList(
            "spark.sql.lance.search.distributed.enabled",
            "spark.sql.lance.search.fts.distributed.enabled")) {
      spark.conf().set(setting, "false");
      String plan = spark.sql(call + ")").queryExecution().executedPlan().toString();
      assertTrue(plan.contains("fallback:") && plan.contains(setting + "=false"), plan);
      spark.conf().set(setting, "true");
    }
    String filtered =
        spark.sql(call + ", filter => 'id > 0')").queryExecution().executedPlan().toString();
    assertTrue(filtered.contains("fallback:") && filtered.contains("filter"), filtered);
    String multi =
        spark
            .sql(call.replace("array('body')", "array('body','body')") + ")")
            .queryExecution()
            .executedPlan()
            .toString();
    assertTrue(multi.contains("fallback:") && multi.contains("exactly one"), multi);
    spark.sql("INSERT INTO " + table + " VALUES (4, 'new lance document', array(4.0,4.0,4.0,4.0))");
    String partial = spark.sql(call + ")").queryExecution().executedPlan().toString();
    assertTrue(partial.contains("fallback:") && partial.contains("cover every fragment"), partial);
  }

  @Test
  public void hybridFallbackKeepsAnExplicitVersion() throws Exception {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    TableCatalog catalog =
        (TableCatalog) spark.sessionState().catalogManager().catalog(CATALOG_NAME);
    LanceDataset dataset =
        (LanceDataset)
            catalog.loadTable(
                Identifier.of(
                    new String[] {"default"}, table.substring(table.lastIndexOf('.') + 1)));
    long version;
    try (var opened = Utils.openDatasetBuilder(dataset.readOptions()).build()) {
      version = opened.version();
    }
    spark.conf().set("spark.sql.lance.search.distributed.enabled", "false");
    String query =
        "SELECT id, _relevance_score FROM HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
            + "search_columns => array('body'), k => 3, version => "
            + version
            + ") ORDER BY _relevance_score DESC, id";
    List<Row> expected = spark.sql(query).collectAsList();
    Dataset<Row> planned = spark.sql(query);
    planned.queryExecution().analyzed();
    spark.sql("DELETE FROM " + table + " WHERE id = 1");
    assertEquals(expected, planned.collectAsList());
  }

  @Test
  public void hybridSearchOnAnEmptyTableReturnsNoRows() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = fullTableName("hybrid_empty");
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, vector ARRAY<FLOAT>) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size'='4')");
    assertTrue(
        spark
            .sql(
                "SELECT * FROM HYBRID_SEARCH(table => '"
                    + table
                    + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
                    + "search_columns => array('body'), k => 3)")
            .collectAsList()
            .isEmpty());
  }

  @Test
  public void hybridBranchCannotSilentlyFallBackToMain() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createHybridTable();
    spark.sql("ALTER TABLE " + table + " CREATE BRANCH hybrid_snapshot");
    spark.sql("DELETE FROM " + table + " WHERE id = 1");
    Exception error =
        assertThrows(
            Exception.class,
            () ->
                spark.sql(
                    "SELECT id FROM HYBRID_SEARCH(table => '"
                        + table
                        + ".branch_hybrid_snapshot"
                        + "', query_vector => array(0.0,0.0,0.0,0.0), query => 'lance', "
                        + "search_columns => array('body'), k => 3)"));
    assertTrue(error.toString().contains("branch or tag"), error.toString());
  }

  @Test
  public void testHybridSearchTableFunction() {
    String fullName = createHybridTable();

    Dataset<Row> result =
        spark.sql(
            "SELECT id, body, _distance, _score, _relevance_score FROM HYBRID_SEARCH('"
                + fullName
                + "', array(0.0, 0.0, 0.0, 0.0), 'lance', 3) "
                + "ORDER BY _relevance_score DESC, id");

    List<Row> rows = result.collectAsList();
    List<Integer> ids = rows.stream().map(row -> row.getInt(0)).collect(Collectors.toList());
    assertEquals(java.util.Arrays.asList(1, 3, 2), ids);
    assertEquals(0.0f, rows.get(0).getFloat(2), 0.001f);
    assertTrue(rows.get(0).getFloat(3) > 0.0f);
    assertTrue(rows.get(0).getFloat(4) > rows.get(1).getFloat(4));
    assertTrue(rows.get(1).getFloat(3) > 0.0f);
    assertTrue(rows.get(1).getFloat(2) > rows.get(0).getFloat(2));
    assertTrue(rows.get(2).isNullAt(3));
    assertTrue(rows.get(2).getFloat(2) > rows.get(0).getFloat(2));

    Dataset<Row> defaultResult =
        spark.sql(
            "SELECT * FROM HYBRID_SEARCH('"
                + fullName
                + "', array(0.0, 0.0, 0.0, 0.0), 'lance', 1) "
                + "ORDER BY _relevance_score DESC, id");
    assertEquals(
        java.util.Arrays.asList("id", "body", "vector", "_distance", "_score", "_relevance_score"),
        java.util.Arrays.asList(defaultResult.columns()));
    Row defaultRow = defaultResult.collectAsList().get(0);
    assertEquals(java.util.Arrays.asList(0.0f, 0.0f, 0.0f, 0.0f), defaultRow.getList(2));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testHybridSearchPrefilterAppliesToBothSides(boolean prefilter) {
    Assumptions.assumeTrue(supportsNamedArguments());
    String fullName = fullTableName("hybrid_prefilter");
    spark.sql(
        "CREATE TABLE "
            + fullName
            + " (id INT NOT NULL, body STRING, vector ARRAY<FLOAT> NOT NULL) USING lance"
            + " TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')");
    spark.sql(
        "INSERT INTO "
            + fullName
            + " SELECT CAST(id AS INT), CASE WHEN id >= 190"
            + " THEN concat('lance ', repeat('padding ', CAST(id - 189 AS INT)))"
            + " ELSE 'lance lance lance' END,"
            + " array(CAST(id AS FLOAT), CAST(id AS FLOAT), CAST(id AS FLOAT), CAST(id AS FLOAT))"
            + " FROM range(200)");
    createFtsIndex(fullName);
    List<Row> rows =
        spark
            .sql(
                "SELECT id, _score FROM HYBRID_SEARCH("
                    + "table => '"
                    + fullName
                    + "', "
                    + "query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'lance', "
                    + "search_columns => array('body'), columns => array('id'), "
                    + "num_results => 5, candidates => 5, filter => 'id >= 190', "
                    + "prefilter => "
                    + prefilter
                    + ") ORDER BY id")
            .collectAsList();
    assertEquals(
        prefilter ? Arrays.asList(190, 191, 192, 193, 194) : Collections.emptyList(),
        rows.stream().map(row -> row.getInt(0)).collect(Collectors.toList()));
    for (Row row : rows) {
      assertFalse(row.isNullAt(1));
      assertTrue(row.getFloat(1) > 0.0f);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"FLOAT", "STRING"})
  public void testFullTextSearchRejectsStoredScore(String scoreType) {
    String fullName = fullTableName("stored_score");
    spark.sql(
        "CREATE TABLE "
            + fullName
            + " (id INT, body STRING, vector ARRAY<FLOAT>, _score "
            + scoreType
            + ") USING lance"
            + " TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')");
    String hybridQuery =
        "SELECT id FROM HYBRID_SEARCH('" + fullName + "', array(0.0, 0.0, 0.0, 0.0), 'lance', 5)";
    String searchQuery =
        "SELECT id FROM SEARCH(table => '"
            + fullName
            + "', query => 'lance', search_columns => array('body'))";
    String[] queries =
        supportsNamedArguments()
            ? new String[] {hybridQuery, searchQuery}
            : new String[] {hybridQuery};
    for (String query : queries) {
      Exception failure = assertThrows(Exception.class, () -> spark.sql(query).collectAsList());
      assertTrue(getDeepMessage(failure).contains("stored '_score' column"));
      assertTrue(getDeepMessage(failure).contains("Rename the stored column"));
    }
  }

  @Test
  public void testVectorSearchRequiresQueryVector() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String fullName = createVectorTable();

    Exception exception =
        assertThrows(
            Exception.class,
            () ->
                spark
                    .sql(
                        "SELECT * FROM VECTOR_SEARCH("
                            + "table => '"
                            + fullName
                            + "', "
                            + "vector_column => 'vec')")
                    .collectAsList());
    assertTrue(getDeepMessage(exception).contains("query_vector is required"));
  }

  @Test
  public void testVectorSearchNamedArguments() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String vectorTable = createVectorTable();

    List<Row> vectorRows =
        spark
            .sql(
                "SELECT id, _distance FROM VECTOR_SEARCH("
                    + "table => '"
                    + vectorTable
                    + "', "
                    + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                    + "vector_column => 'vector', "
                    + "num_results => 2, "
                    + "distance_type => 'l2', "
                    + "bypass_vector_index => true, "
                    + "columns => array('id')) ORDER BY _distance, id")
            .collectAsList();
    assertEquals(2, vectorRows.size());
    assertEquals(0, vectorRows.get(0).getInt(0));

    List<Row> metricOnlyRows =
        spark
            .sql(
                "SELECT * FROM VECTOR_SEARCH("
                    + "table => '"
                    + vectorTable
                    + "', "
                    + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                    + "columns => array('_distance'), "
                    + "filter => 'id >= 0', "
                    + "num_results => 1)")
            .collectAsList();
    assertEquals(1, metricOnlyRows.size());
    assertEquals(1, metricOnlyRows.get(0).size());
    assertEquals(0.0f, metricOnlyRows.get(0).getFloat(0), 0.001f);

    Dataset<Row> vectorRowIdOnly =
        spark.sql(
            "SELECT * FROM VECTOR_SEARCH("
                + "table => '"
                + vectorTable
                + "', "
                + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                + "columns => array('_rowid'), "
                + "num_results => 1)");
    assertEquals(
        java.util.Arrays.asList("_rowid", "_distance"),
        java.util.Arrays.asList(vectorRowIdOnly.columns()));
    Row vectorRowIdOnlyRow = vectorRowIdOnly.collectAsList().get(0);
    assertTrue(vectorRowIdOnlyRow.getLong(0) >= 0);
    assertEquals(0.0f, vectorRowIdOnlyRow.getFloat(1), 0.001f);

    Dataset<Row> vectorWithRowId =
        spark.sql(
            "SELECT * FROM VECTOR_SEARCH("
                + "table => '"
                + vectorTable
                + "', "
                + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                + "columns => array('ID'), "
                + "with_row_id => true, "
                + "num_results => 1)");
    assertEquals(
        java.util.Arrays.asList("id", "_distance", "_rowid"),
        java.util.Arrays.asList(vectorWithRowId.columns()));
    Row vectorRowId = vectorWithRowId.collectAsList().get(0);
    assertEquals(0, vectorRowId.getInt(0));
    assertEquals(0.0f, vectorRowId.getFloat(1), 0.001f);
    assertTrue(vectorRowId.getLong(2) >= 0);
  }

  @Test
  public void testHybridSearchNamedArguments() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String hybridTable = createHybridTable();

    Dataset<Row> hybridWithRowId =
        spark.sql(
            "SELECT * FROM HYBRID_SEARCH("
                + "table => '"
                + hybridTable
                + "', "
                + "query_vector => array(0.0, 0.0, 0.0, 0.0), "
                + "query => 'lance', "
                + "vector_column => 'vector', "
                + "search_columns => array('body'), "
                + "columns => array('ID'), "
                + "num_results => 2, "
                + "candidates => 3, "
                + "rrf_k => 1.0, "
                + "with_row_id => true) "
                + "ORDER BY _relevance_score DESC, id");
    assertEquals(
        java.util.Arrays.asList("id", "_distance", "_score", "_relevance_score", "_rowid"),
        java.util.Arrays.asList(hybridWithRowId.columns()));
    List<Row> hybridRows = hybridWithRowId.collectAsList();
    assertEquals(2, hybridRows.size());
    assertEquals(1, hybridRows.get(0).getInt(0));
    assertEquals(0.0f, hybridRows.get(0).getFloat(1), 0.001f);
    assertTrue(hybridRows.get(0).getFloat(2) > 0.0f);
    assertTrue(hybridRows.get(0).getFloat(3) > hybridRows.get(1).getFloat(3));
    assertTrue(hybridRows.get(0).getLong(4) >= 0);
  }

  @Test
  @Disabled(
      "SEARCH takes queryTable's structuredQuery branch (fullTextQueryJson), which lance-core"
          + " dir.rs does not yet honor; the stringQuery branch used by HYBRID_SEARCH on the same"
          + " queryTable path works. Re-enable after the lance-core bump adds structured support.")
  public void testSearchNamedArguments() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String ftsTable = createFtsTable();

    List<Row> searchRows =
        spark
            .sql(
                "SELECT id, body, _score FROM SEARCH("
                    + "table => '"
                    + ftsTable
                    + "', "
                    + "query => 'lance', "
                    + "search_columns => array('body'), "
                    + "columns => array('id', 'body'), "
                    + "limit => 10) ORDER BY id")
            .collectAsList();
    assertEquals(2, searchRows.size());
    assertEquals(1, searchRows.get(0).getInt(0));

    List<Row> scoreOnlyRows =
        spark
            .sql(
                "SELECT * FROM SEARCH("
                    + "table => '"
                    + ftsTable
                    + "', "
                    + "query => 'lance', "
                    + "columns => array('_score'), "
                    + "filter => 'id >= 0', "
                    + "limit => 1)")
            .collectAsList();
    assertEquals(1, scoreOnlyRows.size());
    assertEquals(1, scoreOnlyRows.get(0).size());
    assertTrue(scoreOnlyRows.get(0).getFloat(0) > 0.0f);

    Dataset<Row> searchRowIdOnly =
        spark.sql(
            "SELECT * FROM SEARCH("
                + "table => '"
                + ftsTable
                + "', "
                + "query => 'lance', "
                + "columns => array('_rowid'), "
                + "limit => 1)");
    assertEquals(
        java.util.Arrays.asList("_rowid", "_score"),
        java.util.Arrays.asList(searchRowIdOnly.columns()));
    Row searchRowIdOnlyRow = searchRowIdOnly.collectAsList().get(0);
    assertTrue(searchRowIdOnlyRow.getLong(0) >= 0);
    assertTrue(searchRowIdOnlyRow.getFloat(1) > 0.0f);

    Dataset<Row> searchWithRowId =
        spark.sql(
            "SELECT * FROM SEARCH("
                + "table => '"
                + ftsTable
                + "', "
                + "query => 'lance', "
                + "columns => array('ID'), "
                + "with_row_id => true, "
                + "limit => 1)");
    assertEquals(
        java.util.Arrays.asList("id", "_score", "_rowid"),
        java.util.Arrays.asList(searchWithRowId.columns()));
    Row searchRowId = searchWithRowId.collectAsList().get(0);
    assertTrue(searchRowId.getInt(0) == 1 || searchRowId.getInt(0) == 3);
    assertTrue(searchRowId.getFloat(1) > 0.0f);
    assertTrue(searchRowId.getLong(2) >= 0);
  }

  @Test
  public void testSearchIntegerArgumentsRejectLossyValues() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createVectorTable();
    String[] invalid = {
      "k => 1.5",
      "k => 4294967297L",
      "k => 2147483648",
      "k => 99999999999999999999999999",
      "k => 0",
      "k => -1",
      "k => NULL",
      "k => '1'",
      "offset => 0.5",
      "offset => -1",
      "offset => 4294967296L",
      "version => 1.5",
      "version => 0",
      "version => -1",
      "version => 9223372036854775808",
      "nprobes => 1.5",
      "nprobes => 0",
      "ef => -1",
      "refine_factor => 0",
      "query_parallelism => -2",
      "query_parallelism => 0.5",
      "k => CAST('NaN' AS DOUBLE)"
    };
    for (String argument : invalid) {
      assertPlanningFailure(
          "VECTOR_SEARCH(table => '"
              + table
              + "', query_vector => array(0.0, 0.0, 0.0, 0.0), "
              + argument
              + ")",
          argument.substring(0, argument.indexOf(" =>")));
    }
    assertPlanningFailure(
        "VECTOR_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), k => 2147483647, offset => 1)",
        "k + offset");
    assertPlanningFailure(
        "SEARCH(table => '"
            + table
            + "', query => 'lance', search_columns => array('id'), k => 1.5)",
        "k");
    assertPlanningFailure(
        "HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'lance',"
            + " k => 2147483647, offset => 1)",
        "k + offset");
    assertPlanningFailure(
        "HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'lance',"
            + " candidates => 1.5)",
        "candidates");
  }

  @Test
  public void testSearchNamedArgumentContract() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createVectorTable();
    String vector =
        "VECTOR_SEARCH(table => '" + table + "', query_vector => array(0.0, 0.0, 0.0, 0.0), ";
    assertPlanningFailure(vector + "filtre => 'id > 0')", "filtre");
    assertPlanningFailure(vector + "k => 1, K => 2)", "k");
    assertPlanningFailure(vector + "k => 1, limit => 2)", "limit");
    assertPlanningFailure(vector + "k => 1, num_results => 2)", "num_results");
    assertPlanningFailure(vector + "index => 'a', index_name => 'b')", "index_name");
    assertPlanningFailure(vector + "query => 'lance')", "query");
    assertPlanningFailure(
        "SEARCH(table => '"
            + table
            + "', query => 'a', search_query => 'b',"
            + " search_columns => array('id'))",
        "search_query");
    assertPlanningFailure(
        "SEARCH(table => '"
            + table
            + "', query => 'a',"
            + " search_columns => array('id'), offset => 1)",
        "offset");
    assertPlanningFailure(
        "HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'a',"
            + " candidates => 1, num_candidates => 2)",
        "num_candidates");
    assertPlanningFailure(
        "HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'a',"
            + " candidates => 1, num_candidates => 2, candidate_count => 3)",
        "candidate_count");
    assertPlanningFailure(
        "HYBRID_SEARCH(table => '"
            + table
            + "', query_vector => array(0.0, 0.0, 0.0, 0.0), query => 'a',"
            + " unknown_option => 'unused')",
        "unknown_option");
  }

  @Test
  public void testVectorSearchExactIntegralAliasesRemainSupported() {
    Assumptions.assumeTrue(supportsNamedArguments());
    String table = createVectorTable();
    for (String alias : Arrays.asList("k", "limit", "num_results")) {
      List<Row> rows =
          spark
              .sql(
                  "SELECT id FROM VECTOR_SEARCH(table => '"
                      + table
                      + "', query_vector => array(0.0, 0.0, 0.0, 0.0), "
                      + alias
                      + " => 1.0, offset => 0.0)")
              .collectAsList();
      assertEquals(1, rows.size());
      assertEquals(0, rows.get(0).getInt(0));
    }
  }

  private void assertPlanningFailure(String function, String parameter) {
    Exception failure =
        assertThrows(
            Exception.class,
            () -> spark.sql("SELECT * FROM " + function).queryExecution().analyzed());
    assertTrue(getDeepMessage(failure).contains(parameter), getDeepMessage(failure));
  }

  /** `SHOW INDEXES` reports segment counts as BIGINT on newer lance-core, INT on older ones. */
  private static int segmentsOf(Row row) {
    Object value = row.get(8);
    return value == null ? 0 : ((Number) value).intValue();
  }

  private List<Integer> idsOf(Dataset<Row> rows) {
    return rows.collectAsList().stream().map(row -> row.getInt(0)).collect(Collectors.toList());
  }

  private static String repeated(String token, int count) {
    StringBuilder text = new StringBuilder();
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        text.append(' ');
      }
      text.append(token);
    }
    return text.toString();
  }

  private String createVectorTable() {
    String fullName = fullTableName("vector_search");
    spark.sql(
        "CREATE TABLE "
            + fullName
            + " (id INT NOT NULL, vector ARRAY<FLOAT> NOT NULL) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')");
    spark.sql(
        "INSERT INTO "
            + fullName
            + " VALUES "
            + "(0, array(0.0, 0.0, 0.0, 0.0)), "
            + "(1, array(1.0, 1.0, 1.0, 1.0)), "
            + "(2, array(10.0, 10.0, 10.0, 10.0))");
    return fullName;
  }

  private String createFtsTable() {
    String fullName = fullTableName("fts_search");
    spark.sql("CREATE TABLE " + fullName + " (id INT NOT NULL, body STRING) USING lance");
    spark.sql(
        "INSERT INTO "
            + fullName
            + " VALUES "
            + "(1, 'lance vector search'), "
            + "(2, 'spark connector table function'), "
            + "(3, 'lance full text search')");
    createFtsIndex(fullName);
    return fullName;
  }

  private String createHybridTable() {
    String fullName = fullTableName("hybrid_search");
    spark.sql(
        "CREATE TABLE "
            + fullName
            + " (id INT NOT NULL, body STRING, vector ARRAY<FLOAT> NOT NULL) USING lance "
            + "TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')");
    spark.sql(
        "INSERT INTO "
            + fullName
            + " VALUES "
            + "(1, 'lance vector search', array(0.0, 0.0, 0.0, 0.0)), "
            + "(2, 'spark connector table function', array(1.0, 1.0, 1.0, 1.0)), "
            + "(3, 'lance full text search', array(10.0, 10.0, 10.0, 10.0))");
    createFtsIndex(fullName);
    return fullName;
  }

  private void createFtsIndex(String fullName) {
    spark.sql(
        "ALTER TABLE "
            + fullName
            + " CREATE INDEX body_fts USING fts (body) WITH ("
            + "base_tokenizer='simple', "
            + "language='English', "
            + "max_token_length=40, "
            + "lower_case=true, "
            + "stem=false, "
            + "remove_stop_words=false, "
            + "ascii_folding=false, "
            + "with_position=true)");
  }

  private String fullTableName(String prefix) {
    return CATALOG_NAME
        + ".default."
        + prefix
        + "_"
        + UUID.randomUUID().toString().replace("-", "");
  }

  private String getDeepMessage(Throwable throwable) {
    StringBuilder builder = new StringBuilder();
    Throwable current = throwable;
    while (current != null) {
      if (current.getMessage() != null) {
        builder.append(current.getMessage()).append('\n');
      }
      current = current.getCause();
    }
    return builder.toString();
  }

  private boolean supportsNamedArguments() {
    return !spark.version().startsWith("3.4.");
  }
}
