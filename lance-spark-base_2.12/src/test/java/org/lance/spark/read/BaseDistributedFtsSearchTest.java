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
package org.lance.spark.read;

import org.lance.Dataset;
import org.lance.WriteParams;
import org.lance.index.Index;
import org.lance.index.IndexOptions;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.ipc.FullTextQuery;
import org.lance.spark.LanceRef;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.internal.DatasetLease;
import org.lance.spark.internal.LeaseRegistry;
import org.lance.spark.read.metric.LanceCustomMetrics;
import org.lance.spark.search.DistributedFtsSettings;
import org.lance.spark.search.FtsPlacementTestSupport;
import org.lance.spark.search.FtsStatsTestSupport;
import org.lance.spark.search.LanceDistributedFtsInputPartition;
import org.lance.spark.search.LanceDistributedFtsScan;
import org.lance.spark.search.LanceSearchInputPartition;
import org.lance.spark.utils.FullTextQueryUtils;
import org.lance.spark.utils.Utils;

import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.metric.CustomTaskMetric;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.execution.datasources.v2.LanceSearchExecutor;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.spark.sql.functions.desc;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A distributed full-text search must return exactly what the namespace {@code queryTable} path
 * returns, with the same scores, while Spark keeps the global sort and limit above one task per FTS
 * index segment.
 */
public abstract class BaseDistributedFtsSearchTest {

  private static final String NS_CATALOG = "fts_dist_ns";
  private static final String FTS_INDEX_OPTIONS =
      "base_tokenizer='simple', language='English', max_token_length=40, lower_case=true, "
          + "stem=false, remove_stop_words=false, ascii_folding=false, with_position=true";

  /** {@link #FTS_INDEX_OPTIONS} in the JSON form the native index API takes. */
  private static final String NATIVE_FTS_OPTIONS =
      "{\"base_tokenizer\":\"simple\",\"language\":\"English\",\"max_token_length\":40,"
          + "\"lower_case\":true,\"stem\":false,\"remove_stop_words\":false,"
          + "\"ascii_folding\":false,\"with_position\":true}";

  /**
   * Three executors (two sharing a host) supplied to the planner so grouping can be observed
   * without a cluster.
   */
  private static final List<LanceSearchExecutor> GROUPING_EXECUTORS =
      Arrays.asList(
          new LanceSearchExecutor("1", "shared-host", 2),
          new LanceSearchExecutor("2", "shared-host", 2),
          new LanceSearchExecutor("3", "other-host", 2));

  private static SparkSession spark;
  private static Path namespaceRoot;

  @TempDir static Path tempDir;

  @BeforeAll
  static void startSpark() throws IOException {
    namespaceRoot = tempDir.resolve("nsroot");
    Files.createDirectories(namespaceRoot);
    spark =
        SparkSession.builder()
            .appName("lance-distributed-fts-test")
            .master("local[4]")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.defaultCatalog", NS_CATALOG)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.catalog." + NS_CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + NS_CATALOG + ".impl", "dir")
            .config("spark.sql.catalog." + NS_CATALOG + ".root", namespaceRoot.toString())
            .config("spark.sql.catalog." + NS_CATALOG + ".single_level_ns", "true")
            .getOrCreate();
    spark.sparkContext().setLogLevel("WARN");
  }

  @AfterAll
  static void stopSpark() {
    if (spark != null) {
      spark.stop();
      spark = null;
    }
  }

  @Test
  void scoreAndRowIdOrderingKeepsTheDistributedScan() throws Exception {
    String table = "fts_tied_candidates";
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    for (int fragment = 0; fragment < 3; fragment++) {
      spark.sql(
          "INSERT INTO "
              + table
              + " SELECT /*+ COALESCE(1) */ * FROM VALUES ("
              + (fragment * 3)
              + ", 'alpha beta'), ("
              + (fragment * 3 + 1)
              + ", 'alpha beta'), ("
              + (fragment * 3 + 2)
              + ", 'alpha beta') AS t(id, body)");
    }
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");
    String previousEnabled = spark.conf().get(DistributedFtsSettings.ENABLED_CONF, null);
    String previousDeferral = spark.conf().get(DEFERRAL_MODE_CONF, null);
    String previousGrouping =
        spark.conf().get(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, null);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      LanceDistributedFtsScan probe = scanOf(table);
      InputPartition[] segments = probe.planInputPartitions();
      assertTrue(segments.length > 1, "the fixture must contain multiple actual FTS segments");
      for (InputPartition segment : segments) {
        List<Row> ties = readPartitions(probe, new InputPartition[] {segment}, 3);
        assertEquals(3, ties.size(), "each segment must have more than k=2 tied hits");
        assertEquals(1, ties.stream().map(row -> row.getFloat(1)).distinct().count());
      }
      String all =
          "SELECT id, `_rowid`, `_score` FROM "
              + table
              + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC, `_rowid` ASC";
      List<Row> expected = spark.sql(all).collectAsList().subList(0, 2);
      String bounded = all + " LIMIT 2";
      assertTrue(explain(bounded).contains("LanceDistributedFtsScan"), explain(bounded));
      assertEquals(expected, spark.sql(bounded).collectAsList());
      for (String unsupported :
          new String[] {all.replace("`_rowid` ASC", "`_rowid` DESC"), all + ", id ASC"}) {
        String limited = unsupported + " LIMIT 2";
        assertFalse(explain(limited).contains("LanceDistributedFtsScan"), explain(limited));
        assertEquals(
            spark.sql(unsupported).collectAsList().subList(0, 2),
            spark.sql(limited).collectAsList());
      }
    } finally {
      restoreConf(spark, DEFERRAL_MODE_CONF, previousDeferral);
      restoreConf(spark, DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, previousGrouping);
      restoreConf(spark, DistributedFtsSettings.ENABLED_CONF, previousEnabled);
    }
  }

  private static void restoreConf(SparkSession spark, String key, String previous) {
    if (previous != null) {
      spark.conf().set(key, previous);
    } else {
      spark.conf().unset(key);
    }
  }

  @Test
  void distributedFtsMatchesTheNamespacePath() {
    String table = "dist_fts";
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    List<String> docs =
        java.util.Arrays.asList(
            "alpha beta",
            "alpha beta gamma",
            "alpha beta gamma delta",
            "alpha beta alpha",
            "beta gamma",
            "alpha delta epsilon");
    for (int id = 0; id < docs.size(); id++) {
      spark.sql("INSERT INTO " + table + " VALUES (" + id + ", '" + docs.get(id) + "')");
    }
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");

    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();
    String baselinePlan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertFalse(baseline.isEmpty(), "the namespace path should return hits");
    assertFalse(
        baselinePlan.contains("LanceDistributedFtsScan"),
        "the flag is off, the scan must not be the distributed one:\n" + baselinePlan);

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    String distributedPlan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertTrue(
        distributedPlan.contains("LanceDistributedFtsScan"),
        "the flag is on, the distributed scan must plan:\n" + distributedPlan);
    List<Row> distributed = spark.sql(query).collectAsList();

    assertEquals(baseline.size(), distributed.size(), "same number of rows");
    for (int i = 0; i < baseline.size(); i++) {
      assertEquals(baseline.get(i).getInt(0), distributed.get(i).getInt(0), "row " + i);
      assertEquals(
          baseline.get(i).getFloat(1), distributed.get(i).getFloat(1), 1e-6f, "score " + i);
    }
  }

  @Test
  void canonicalFullTextOptionSupportsPredicateReplacement() {
    String table = "dist_fts_canonical_option";
    createTextTable(table);
    String view = "canonical_fts_input";
    spark
        .read()
        .option(
            "FULL_TEXT_QUERY",
            FullTextQueryUtils.fullTextQueryToString(FullTextQuery.match("unmatchedtoken", "body")))
        .table(table)
        .createOrReplaceTempView(view);
    try {
      List<Row> expected =
          spark
              .sql("SELECT id FROM " + table + " WHERE lance_match(body, 'alpha beta') ORDER BY id")
              .collectAsList();
      List<Row> actual =
          spark
              .sql("SELECT id FROM " + view + " WHERE lance_match(body, 'alpha beta') ORDER BY id")
              .collectAsList();
      assertFalse(expected.isEmpty());
      assertEquals(expected, actual);
    } finally {
      spark.catalog().dropTempView(view);
    }
  }

  @Test
  void canonicalFullTextOptionIsRecognizedByPayloadDeferral() {
    String table = "dist_fts_canonical_defer";
    createTextTable(table);
    String view = "canonical_fts_defer_input";
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DEFERRAL_CONF, "force");
    try {
      spark
          .read()
          .option(
              "full_text_query",
              FullTextQueryUtils.fullTextQueryToString(FullTextQuery.match("alpha beta", "body")))
          // Reproduce the relation marker the predicate rule supplies before payload planning.
          .option(LanceSparkReadOptions.CONFIG_FTS_PREDICATE_PUSHDOWN, "true")
          .table(table)
          .selectExpr("id", "body", "`_score`")
          .createOrReplaceTempView(view);
      String query = "SELECT id, `_score` FROM " + view + " ORDER BY `_score` DESC LIMIT 3";
      assertTrue(
          spark
              .sql(query)
              .queryExecution()
              .executedPlan()
              .toString()
              .contains("LanceFetchPayload"));
      assertFalse(spark.sql(query).collectAsList().isEmpty());
    } finally {
      spark.catalog().dropTempView(view);
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /** The switch that selects the deferred payload plan. */
  private static final String DEFERRAL_CONF = "spark.sql.lance.search.payload.deferral.mode";

  /**
   * Deferring the payload on the {@code lance_match} path is the point of card #3348: the
   * distributed scan returns only what the ranking needs, the global top-k runs first, and the
   * payload is fetched for those winners. The rows must be the fused plan's rows, score included.
   *
   * <p>The deferral only applies to the segment-parallel scan, which is the plan whose per-segment
   * top-k reads the payload columns and the only one that publishes the snapshot the fetch reads.
   * With that scan off the query runs in a single task, where the payload is read for the winners
   * alone, so there is nothing to defer - hence the explicit switch below.
   */
  @Test
  void deferredPayloadServesTheLanceMatchPathWithTheSameRows() {
    String table = "dist_fts_defer";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    String modeConf = DEFERRAL_CONF;
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(modeConf, "off");
    try {
      List<Row> fused = spark.sql(query).collectAsList();
      assertFalse(fused.isEmpty(), "the fused plan should return hits");

      spark.conf().set(modeConf, "force");
      String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
      assertTrue(
          plan.contains("LanceFetchPayload"),
          "a forced deferral must fetch the payload after the ranking:\n" + plan);

      List<Row> deferred = spark.sql(query).collectAsList();
      assertEquals(fused.size(), deferred.size(), "same number of rows");
      for (int i = 0; i < fused.size(); i++) {
        assertEquals(fused.get(i).getInt(0), deferred.get(i).getInt(0), "row " + i);
        assertEquals(fused.get(i).getFloat(1), deferred.get(i).getFloat(1), 1e-6f, "score " + i);
      }
    } finally {
      spark.conf().set(modeConf, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * The predicate form has no per-query argument surface, so it reads the same session switch and
   * the same default as {@code SEARCH}: {@code auto} inside the calibrated window, fused outside
   * it, and an explicit {@code off} restores the fused plan.
   */
  @Test
  void lanceMatchDefaultsToTheAutoWindow() {
    String table = "dist_fts_default_auto";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().unset(DEFERRAL_CONF);
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);

      for (int k : new int[] {10, 2000}) {
        String plan =
            spark.sql("EXPLAIN " + lanceMatchTopKSql(table, k)).collectAsList().toString();
        assertFalse(
            plan.contains("LanceFetchPayload"),
            "an unset switch keeps lance_match fused outside the window for k=" + k + ":\n" + plan);
        assertTrue(
            plan.contains("LanceDistributedFtsScan"),
            "the fused plan is still the segment-parallel scan for k=" + k + ":\n" + plan);
      }
      String inside =
          spark.sql("EXPLAIN " + lanceMatchTopKSql(table, 100)).collectAsList().toString();
      assertTrue(
          inside.contains("LanceFetchPayload"),
          "an unset switch must default lance_match to auto inside the window:\n" + inside);

      spark.conf().set(DEFERRAL_CONF, "off");
      String fused =
          spark.sql("EXPLAIN " + lanceMatchTopKSql(table, 100)).collectAsList().toString();
      assertFalse(
          fused.contains("LanceFetchPayload"),
          "an explicit mode=off must win over the lance_match default:\n" + fused);
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * The deferral is off by default: a session that did not opt in must keep planning the fused
   * distributed scan, with no fetch above the ranking, and the same rows.
   */
  @Test
  void deferralOffKeepsTheFusedLanceMatchPlan() {
    String table = "dist_fts_defer_off";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DEFERRAL_CONF, "off");
    try {
      String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
      assertFalse(
          plan.contains("LanceFetchPayload"), "mode=off must keep the fused plan:\n" + plan);
      assertTrue(
          plan.contains("LanceDistributedFtsScan"),
          "the fused plan is the segment-parallel scan:\n" + plan);
      List<Row> fused = spark.sql(query).collectAsList();
      assertFalse(fused.isEmpty(), "the fused plan should return hits");

      spark.conf().set(DEFERRAL_CONF, "force");
      assertSameIdAndScore(fused, spark.sql(query).collectAsList());
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * A filter on a payload column cannot be deferred: {@code id >= 2} has to be applied before the
   * ranking, while the narrow scan does not read {@code id} at all. Evaluating it after the global
   * top-k would drop winners and answer a different question, so this shape keeps the fused plan -
   * and, as the switch promises, still returns the fused rows.
   */
  @Test
  void aFilterOnAPayloadColumnKeepsTheFusedPlan() {
    String table = "dist_fts_defer_filter";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') AND id >= 2"
            + " ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DEFERRAL_CONF, "off");
    try {
      List<Row> fused = spark.sql(query).collectAsList();
      assertFalse(fused.isEmpty(), "the filtered query should return hits");

      spark.conf().set(DEFERRAL_CONF, "force");
      String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
      assertFalse(
          plan.contains("LanceFetchPayload"),
          "a filter on a payload column keeps the fused plan:\n" + plan);
      assertSameIdAndScore(fused, spark.sql(query).collectAsList());
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * The fetch must hand the winners back in rank order: the deferred plan splits the fetch into
   * row-id ranges (or reorders them on one task), so an order bug would only show as a mis-ordered
   * result, not as a missing row.
   */
  @Test
  void deferredPayloadKeepsTheRankOrder() {
    String table = "dist_fts_defer_rank";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 4";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DEFERRAL_CONF, "off");
    try {
      List<Row> fused = spark.sql(query).collectAsList();
      assertEquals(4, fused.size(), "the corpus has at least four hits");

      spark.conf().set(DEFERRAL_CONF, "force");
      String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
      assertTrue(plan.contains("LanceFetchPayload"), "the deferral must plan:\n" + plan);
      List<Row> deferred = spark.sql(query).collectAsList();

      assertSameIdAndScore(fused, deferred);
      for (int i = 1; i < deferred.size(); i++) {
        assertTrue(
            deferred.get(i - 1).getFloat(1) >= deferred.get(i).getFloat(1),
            "row " + i + " is out of rank order: " + deferred);
      }
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * The payload is fetched by row id for the winners only, so every payload column - including the
   * search column the narrow scan dropped - and the row identity have to come back unchanged.
   */
  @Test
  void deferredPayloadFetchesTheSearchColumnAndTheRowId() {
    String table = "dist_fts_defer_body";
    createTextTable(table);
    String query =
        "SELECT id, body, `_rowid`, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 4";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DEFERRAL_CONF, "off");
    try {
      List<Row> fused = spark.sql(query).collectAsList();
      assertFalse(fused.isEmpty(), "the fused plan should return hits");

      spark.conf().set(DEFERRAL_CONF, "force");
      String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
      assertTrue(plan.contains("LanceFetchPayload"), "the deferral must plan:\n" + plan);
      List<Row> deferred = spark.sql(query).collectAsList();

      assertEquals(fused.size(), deferred.size(), "same number of rows");
      for (int i = 0; i < fused.size(); i++) {
        assertEquals(fused.get(i).getInt(0), deferred.get(i).getInt(0), "row " + i);
        assertEquals(fused.get(i).getString(1), deferred.get(i).getString(1), "body " + i);
        assertEquals(fused.get(i).getLong(2), deferred.get(i).getLong(2), "rowid " + i);
        assertEquals(fused.get(i).getFloat(3), deferred.get(i).getFloat(3), 1e-6f, "score " + i);
      }
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * The sort key need not be in the result: Spark then keeps a projection above the sort ({@code
   * SELECT *} plans as {@code Limit} over {@code Project [id, body]} over the sort), and the
   * payload is whatever the projection exposes. Deferring that shape is the common case - it is
   * what a dashboard asks for.
   */
  @Test
  void deferredPayloadServesAQueryThatDoesNotSelectTheScore() {
    String table = "dist_fts_defer_star";
    createTextTable(table);
    String query =
        "SELECT * FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DEFERRAL_CONF, "off");
    try {
      List<Row> fused = spark.sql(query).collectAsList();
      assertFalse(fused.isEmpty(), "the fused plan should return hits");

      spark.conf().set(DEFERRAL_CONF, "force");
      String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
      assertTrue(plan.contains("LanceFetchPayload"), "the deferral must plan:\n" + plan);
      List<Row> deferred = spark.sql(query).collectAsList();

      assertEquals(fused.size(), deferred.size(), "same number of rows");
      for (int i = 0; i < fused.size(); i++) {
        assertEquals(fused.get(i).getInt(0), deferred.get(i).getInt(0), "row " + i);
        assertEquals(fused.get(i).getString(1), deferred.get(i).getString(1), "body " + i);
      }
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /** Row-by-row comparison of an {@code (id, _score)} result. */
  private static void assertSameIdAndScore(List<Row> expected, List<Row> actual) {
    assertEquals(expected.size(), actual.size(), "same number of rows");
    for (int i = 0; i < expected.size(); i++) {
      assertEquals(expected.get(i).getInt(0), actual.get(i).getInt(0), "row " + i);
      assertEquals(expected.get(i).getFloat(1), actual.get(i).getFloat(1), 1e-6f, "score " + i);
    }
  }

  @Test
  void aSecondQueryReusesTheDatasetAnEarlierTaskOpened() {
    String table = "dist_fts_lease";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    DatasetLease.resetForTest();
    try {
      org.apache.spark.sql.Dataset<Row> firstResult = spark.sql(query);
      List<Row> first = firstResult.collectAsList();
      LeaseRegistry.Stats afterFirst = DatasetLease.stats();
      long acquisitions = afterFirst.opens() + afterFirst.hits();
      assertTrue(
          acquisitions > 1,
          "the fixture must plan more than one segment task, lease stats: " + afterFirst);
      assertEquals(
          1L,
          afterFirst.opens(),
          "one open must serve every segment task on this executor, lease stats: " + afterFirst);
      assertEquals(
          acquisitions - 1,
          afterFirst.hits(),
          "every other segment task must reuse that open, lease stats: " + afterFirst);

      // The counters are task metrics, so the scan has to declare them for the UI to show them.
      String metrics = scanMetrics(firstResult.queryExecution().executedPlan());
      assertTrue(
          metrics.contains("numDatasetOpens") && metrics.contains("numDatasetLeaseHits"),
          "the lease counters must be declared and reported:\n" + metrics);

      List<Row> second = spark.sql(query).collectAsList();
      LeaseRegistry.Stats afterSecond = DatasetLease.stats();
      assertEquals(
          1L,
          afterSecond.opens(),
          "a second query on the same version must not open the dataset again, lease stats: "
              + afterSecond);
      assertEquals(
          acquisitions * 2 - 1,
          afterSecond.hits(),
          "the open must survive the query and serve the next one, lease stats: " + afterSecond);
      assertEquals(first, second, "reuse must not change the answer");
    } finally {
      DatasetLease.resetForTest();
    }
  }

  @Test
  void everySegmentPrefersAStableExecutor() {
    String table = "dist_fts_affinity";
    createTextTable(table);
    LanceDistributedFtsScan scan = scanOf(table);
    List<LanceSearchExecutor> executors = GROUPING_EXECUTORS;
    List<String> locations =
        executors.stream().map(LanceSearchExecutor::preferredLocation).collect(Collectors.toList());
    spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "true");
    try {
      FtsPlacementTestSupport.pinToExecutors(scan, executors);
      InputPartition[] first = scan.planInputPartitions();
      assertTrue(first.length > 1, "the fixture must plan more than one segment");
      InputPartition[] second = scan.planInputPartitions();
      assertEquals(first.length, second.length, "the same version must plan the same segments");
      for (int i = 0; i < first.length; i++) {
        LanceDistributedFtsInputPartition left = (LanceDistributedFtsInputPartition) first[i];
        LanceDistributedFtsInputPartition right = (LanceDistributedFtsInputPartition) second[i];
        assertEquals(left.getSegmentUuids(), right.getSegmentUuids(), "segment " + i);
        String[] preferred = left.preferredLocations();
        assertEquals(1, preferred.length, "affinity pins a segment to exactly one host");
        assertTrue(locations.contains(preferred[0]), "a segment only prefers an executor host");
        assertEquals(
            preferred[0],
            right.preferredLocations()[0],
            "the same segment and host list must pick the same host");
      }

      // A different executor set still places every segment, deterministically.
      FtsPlacementTestSupport.pinToExecutors(
          scan, Collections.singletonList(new LanceSearchExecutor("4", "host-z", 1)));
      InputPartition[] resized = scan.planInputPartitions();
      for (int i = 0; i < resized.length; i++) {
        assertEquals(
            "executor_host-z_4",
            ((LanceDistributedFtsInputPartition) resized[i]).preferredLocations()[0],
            "segment " + i + " must follow the executor set");
      }

      // The switch is what decides whether placement is pinned at all.
      spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "false");
      assertFalse(DistributedFtsSettings.affinityEnabled());
      for (InputPartition partition : scan.planInputPartitions()) {
        assertEquals(
            0,
            ((LanceDistributedFtsInputPartition) partition).preferredLocations().length,
            "with affinity off the scheduler keeps full freedom");
      }
    } finally {
      spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "true");
    }
  }

  /**
   * Grouping is a planning change only: every segment must still be searched exactly once, in the
   * chunk of the host it already prefers, and a chunk's fragment scope must be the union of its
   * segments' fragments. Each host gets one task per core, capped by its segment count.
   */
  @Test
  void groupingPlansOneTaskPerExecutorPerSlotCoveringEverySegment() {
    String table = "dist_fts_grouping_plan";
    createTextTable(table);
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "true");
    int slots = 2;
    try {
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      LanceDistributedFtsScan scan = scanOf(table);
      FtsPlacementTestSupport.pinToExecutors(scan, GROUPING_EXECUTORS);
      FtsPlacementTestSupport.pinGroupingSlots(scan, slots);
      InputPartition[] perSegment = scan.planInputPartitions();
      assertTrue(perSegment.length > 1, "the fixture must plan more than one segment");

      Map<UUID, String> hostOfSegment = new LinkedHashMap<>();
      Map<UUID, List<Integer>> fragmentsOfSegment = new LinkedHashMap<>();
      for (InputPartition partition : perSegment) {
        LanceDistributedFtsInputPartition segment = (LanceDistributedFtsInputPartition) partition;
        assertEquals(1, segment.getSegmentUuids().size(), "a per-segment plan owns one segment");
        UUID uuid = segment.getSegmentUuids().get(0);
        hostOfSegment.put(uuid, segment.preferredLocations()[0]);
        fragmentsOfSegment.put(uuid, segment.getFragmentIds());
      }
      Map<String, List<UUID>> segmentsOfHost = new LinkedHashMap<>();
      for (Map.Entry<UUID, String> entry : hostOfSegment.entrySet()) {
        segmentsOfHost
            .computeIfAbsent(entry.getValue(), host -> new ArrayList<>())
            .add(entry.getKey());
      }

      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "true");
      InputPartition[] grouped = scan.planInputPartitions();

      int expectedTasks = 0;
      for (List<UUID> hostSegments : segmentsOfHost.values()) {
        expectedTasks += Math.min(slots, hostSegments.size());
      }
      assertEquals(
          expectedTasks, grouped.length, "one task per core, capped by the host's segments");

      Map<String, List<UUID>> plannedOfHost = new LinkedHashMap<>();
      Set<UUID> searched = new LinkedHashSet<>();
      for (InputPartition partition : grouped) {
        LanceDistributedFtsInputPartition group = (LanceDistributedFtsInputPartition) partition;
        assertEquals(1, group.preferredLocations().length, "a task prefers its one host");
        String host = group.preferredLocations()[0];
        assertTrue(segmentsOfHost.containsKey(host), "a task only prefers a host with segments");
        plannedOfHost
            .computeIfAbsent(host, key -> new ArrayList<>())
            .addAll(group.getSegmentUuids());
        for (UUID uuid : group.getSegmentUuids()) {
          assertEquals(hostOfSegment.get(uuid), host, "a task only searches its host's segments");
          assertTrue(searched.add(uuid), "segment " + uuid + " must be searched exactly once");
        }
        Set<Integer> expectedFragments = new LinkedHashSet<>();
        for (UUID uuid : group.getSegmentUuids()) {
          expectedFragments.addAll(fragmentsOfSegment.get(uuid));
        }
        assertEquals(
            new ArrayList<>(expectedFragments), group.getFragmentIds(), "fragments of " + host);
      }
      assertEquals(hostOfSegment.keySet(), searched, "grouping must not lose a segment");
      assertEquals(
          segmentsOfHost, plannedOfHost, "a host's tasks must cover its segments in plan order");
      for (Map.Entry<String, List<UUID>> entry : segmentsOfHost.entrySet()) {
        int hostTasks = 0;
        for (InputPartition partition : grouped) {
          if (((LanceDistributedFtsInputPartition) partition)
              .preferredLocations()[0].equals(entry.getKey())) {
            hostTasks++;
          }
        }
        assertEquals(
            Math.min(slots, entry.getValue().size()),
            hostTasks,
            "the task count of " + entry.getKey() + " must be its core budget");
        assertTrue(hostTasks <= slots, "a host must never run more tasks than its cores");
      }
    } finally {
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * Without a pinned slot budget the scan reads {@code spark.executor.cores}; the test session
   * leaves it unset, so the default four applies and every host gets at most four tasks.
   */
  @Test
  void groupingSplitsEachHostByItsExecutorCores() {
    String table = "dist_fts_grouping_cores";
    createTextTable(table);
    // The scan reads the same conf on the driver; this is the number the plan must follow.
    int cores = spark.sparkContext().getConf().getInt("spark.executor.cores", 4);
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "true");
    try {
      LanceDistributedFtsScan scan = scanOf(table);
      FtsPlacementTestSupport.pinToExecutors(scan, GROUPING_EXECUTORS);
      InputPartition[] perSegment = scan.planInputPartitions();
      Map<String, Integer> segmentsPerHost = new LinkedHashMap<>();
      for (InputPartition partition : perSegment) {
        String host = ((LanceDistributedFtsInputPartition) partition).preferredLocations()[0];
        segmentsPerHost.merge(host, 1, Integer::sum);
      }
      int expected = 0;
      for (int onHost : segmentsPerHost.values()) {
        expected += Math.min(cores, onHost);
      }
      assertEquals(
          expected,
          scan.planInputPartitions().length,
          "the default core budget of " + cores + " must split each host");
    } finally {
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void groupedSegmentsReturnTheSameTopK() throws IOException {
    String table = "dist_fts_grouping_rows";
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    for (int id = 0; id < 8; id++) {
      // A rising term frequency and a varying document length give every row its own BM25 score,
      // so the global top-k cannot be undone by a tie at the boundary.
      String body = "alpha" + " beta".repeat(id % 4 + 1) + " x".repeat(id % 5);
      spark.sql("INSERT INTO " + table + " VALUES (" + id + ", '" + body + "')");
    }
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baseline = spark.sql(query).collectAsList();
    assertFalse(baseline.isEmpty(), "the namespace path should return hits");

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    try {
      LanceDistributedFtsScan scan = scanOf(table);
      FtsPlacementTestSupport.pinToExecutors(scan, GROUPING_EXECUTORS);
      // Two slots per host force multi-segment tasks, which is the shape the switch exists for.
      FtsPlacementTestSupport.pinGroupingSlots(scan, 2);
      List<Row> perSegment = readPartitions(scan, scan.planInputPartitions(), 3);

      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "true");
      List<Row> grouped = readPartitions(scan, scan.planInputPartitions(), 3);

      assertEquals(baseline, perSegment, "the per-segment plan matches the namespace path");
      assertEquals(perSegment, grouped, "grouping must not change the merged top-k");

      // Through the planner: a local session reports one executor host, so the query runs as a
      // single grouped task that searches every segment in one scan.
      List<Row> viaSession = spark.sql(query).collectAsList();
      assertEquals(baseline, viaSession, "the grouped plan must match end to end");
    } finally {
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void aGroupedTaskReportsEverySegmentItSearches() throws IOException {
    String table = "dist_fts_grouping_metrics";
    createTextTable(table);
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "true");
    try {
      LanceDistributedFtsScan scan = scanOf(table);
      FtsPlacementTestSupport.pinToExecutors(scan, GROUPING_EXECUTORS);
      // One slot per host: the six segments of this fixture fit in that budget, so every task owns
      // more than one segment and the per-task counters are what the grouping is measured by.
      FtsPlacementTestSupport.pinGroupingSlots(scan, 1);
      PartitionReaderFactory factory = scan.createReaderFactory();
      Set<UUID> allSegments = new LinkedHashSet<>();
      Set<Integer> allFragments = new LinkedHashSet<>();
      long reportedSegments = 0;
      long reportedFragments = 0;
      boolean sawGroup = false;
      for (InputPartition partition : scan.planInputPartitions()) {
        LanceDistributedFtsInputPartition group = (LanceDistributedFtsInputPartition) partition;
        allSegments.addAll(group.getSegmentUuids());
        allFragments.addAll(group.getFragmentIds());
        try (PartitionReader<ColumnarBatch> reader = factory.createColumnarReader(partition)) {
          while (reader.next()) {
            reader.get();
          }
          Map<String, Long> metrics = new HashMap<>();
          for (CustomTaskMetric metric : reader.currentMetricsValues()) {
            metrics.put(metric.name(), metric.value());
          }
          assertEquals(
              (long) group.getSegmentUuids().size(),
              metrics.get(LanceCustomMetrics.NUM_FTS_SEGMENTS_SEARCHED),
              "the task reports every segment it owns");
          assertEquals(
              (long) group.getFragmentIds().size(),
              metrics.get(LanceCustomMetrics.NUM_FTS_FRAGMENTS_SEARCHED),
              "the task reports the fragments it covers");
        }
        reportedSegments += group.getSegmentUuids().size();
        reportedFragments += group.getFragmentIds().size();
        sawGroup |= group.getSegmentUuids().size() > 1;
      }
      assertTrue(sawGroup, "one slot per host must leave at least one task with several segments");
      assertEquals(allSegments.size(), reportedSegments, "each segment is searched once");
      assertEquals(allFragments.size(), reportedFragments, "each fragment is searched once");
    } finally {
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * Grouping is a refinement of affinity: without a host to group by there is nothing to group, so
   * planning keeps one task per segment and no segment is dropped.
   */
  @Test
  void groupingWithoutAnExecutorKeepsOneTaskPerSegment() {
    String table = "dist_fts_grouping_no_host";
    createTextTable(table);
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
    try {
      LanceDistributedFtsScan scan = scanOf(table);
      FtsPlacementTestSupport.pinToExecutors(scan, GROUPING_EXECUTORS);
      InputPartition[] original = scan.planInputPartitions();
      int perSegment = original.length;
      Set<String> owners = new LinkedHashSet<>();
      for (InputPartition partition : original) {
        owners.add(partition.preferredLocations()[0]);
      }
      assertTrue(perSegment > 1, "the fixture must plan more than one segment");

      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "true");
      // No executor visible at planning time: no host to group by.
      FtsPlacementTestSupport.pinToExecutors(scan, Collections.emptyList());
      InputPartition[] withoutHost = scan.planInputPartitions();
      assertEquals(perSegment, withoutHost.length, "every segment keeps its own task");
      for (InputPartition partition : withoutHost) {
        assertEquals(
            0,
            ((LanceDistributedFtsInputPartition) partition).preferredLocations().length,
            "there is no host to prefer");
      }

      // Grouping implies affinity even when the independent affinity switch is off.
      FtsPlacementTestSupport.pinToExecutors(scan, GROUPING_EXECUTORS);
      FtsPlacementTestSupport.pinGroupingSlots(scan, 1);
      spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "false");
      InputPartition[] grouped = scan.planInputPartitions();
      assertEquals(owners.size(), grouped.length, "one group per owning executor at one slot");
      for (InputPartition partition : grouped) {
        assertEquals(
            1, partition.preferredLocations().length, "grouping implies executor affinity");
      }
    } finally {
      spark.conf().set(DistributedFtsSettings.AFFINITY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SEGMENT_GROUPING_ENABLED_CONF, "false");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void distributedFtsReportsSegmentMetrics() {
    String table = "dist_fts_metrics";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 2";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    org.apache.spark.sql.Dataset<Row> rows = spark.sql(query);
    rows.collectAsList();
    String metrics = scanMetrics(rows.queryExecution().executedPlan());
    assertTrue(
        metrics.contains("numFtsSegmentsSearched"),
        "the segment task metric must be declared and reported:\n" + metrics);
  }

  /**
   * The profile switch must not change what a normal query reports: without it the scan declares
   * exactly the two segment counters; with it the timings and native cache counters appear and are
   * actually sampled (a positive open time), not just declared.
   */
  @Test
  void profileMetricsAreDeclaredOnlyWhenEnabled() {
    String table = "dist_fts_profile";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 2";
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    try {
      spark.conf().set(DistributedFtsSettings.PROFILE_ENABLED_CONF, "false");
      org.apache.spark.sql.Dataset<Row> plain = spark.sql(query);
      plain.collectAsList();
      String plainMetrics = scanMetrics(plain.queryExecution().executedPlan());
      assertTrue(
          plainMetrics.contains("numFtsSegmentsSearched"),
          "the default metric set must stay intact:\n" + plainMetrics);
      assertFalse(
          plainMetrics.contains("numIndexCacheHits"),
          "profile off must not declare the profile counters:\n" + plainMetrics);
      assertFalse(
          plainMetrics.contains("datasetOpenTimeNs"),
          "profile off must not declare the timing metrics:\n" + plainMetrics);

      spark.conf().set(DistributedFtsSettings.PROFILE_ENABLED_CONF, "true");
      org.apache.spark.sql.Dataset<Row> profiled = spark.sql(query);
      profiled.collectAsList();
      String profileMetrics = scanMetrics(profiled.queryExecution().executedPlan());
      for (String name :
          new String[] {
            "numFtsSegmentsSearched",
            "numIndexCacheHits",
            "numIndexCacheMisses",
            "datasetOpenTimeNs",
            "scannerCreateTimeNs",
            "batchLoadTimeNs"
          }) {
        assertTrue(profileMetrics.contains(name), name + " missing:\n" + profileMetrics);
      }
      java.util.regex.Matcher open =
          java.util.regex.Pattern.compile("datasetOpenTimeNs -> SQLMetric\\(.*?value: (\\d+)")
              .matcher(profileMetrics);
      assertTrue(open.find(), "the open time must be sampled:\n" + profileMetrics);
      assertTrue(
          Long.parseLong(open.group(1)) > 0,
          "a task that opened the dataset reports a positive open time:\n" + profileMetrics);
    } finally {
      spark.conf().set(DistributedFtsSettings.PROFILE_ENABLED_CONF, "false");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void aPhraseQueryKeepsTheNamespacePath() {
    String table = "dist_fts_phrase";
    createTextTable(table);
    String query =
        "SELECT id FROM "
            + table
            + " WHERE lance_match_phrase(body, 'alpha beta')"
            + " ORDER BY `_score` DESC LIMIT 2";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertFalse(
        plan.contains("LanceDistributedFtsScan"),
        "only a simple match on one column is planned per segment:\n" + plan);
    assertEquals(baseline, spark.sql(query).collectAsList());
  }

  @Test
  void fuzzinessZeroSelectsTheDistributedPlan() {
    String table = "dist_fts_nofuzz";
    createTextTable(table);
    // The standard benchmark harness passes `fuzziness=0`; it disables expansion, so the plan
    // must still be the segment-parallel one.
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta', 'fuzziness=0')"
            + " ORDER BY `_score` DESC LIMIT 2";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertTrue(
        plan.contains("LanceDistributedFtsScan"),
        "fuzziness=0 must keep the distributed plan:\n" + plan);
    List<Row> distributed = spark.sql(query).collectAsList();
    assertEquals(baseline.size(), distributed.size());
    for (int i = 0; i < baseline.size(); i++) {
      assertEquals(baseline.get(i).getInt(0), distributed.get(i).getInt(0));
      assertEquals(baseline.get(i).getFloat(1), distributed.get(i).getFloat(1), 1e-6f);
    }
  }

  @Test
  void aFilteredQueryKeepsTheNamespacePath() {
    String table = "dist_fts_filtered";
    createTextTable(table);
    String query =
        "SELECT id FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') AND id > 0"
            + " ORDER BY `_score` DESC LIMIT 2";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertFalse(
        plan.contains("LanceDistributedFtsScan"),
        "a pushed scalar filter must keep the namespace path:\n" + plan);
    List<Row> rows = spark.sql(query).collectAsList();
    assertEquals(baseline, rows);
  }

  @Test
  void aNonScoreOrderKeepsTheNamespacePath() {
    String table = "dist_fts_order";
    createTextTable(table);
    String query =
        "SELECT id FROM " + table + " WHERE lance_match(body, 'alpha beta') ORDER BY id LIMIT 2";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertFalse(
        plan.contains("LanceDistributedFtsScan"),
        "only ORDER BY _score DESC bounds the per-segment top-k:\n" + plan);
    assertEquals(baseline, spark.sql(query).collectAsList());
  }

  @Test
  void distributedFtsMatchesTheNamespacePathOnALargerCorpus() {
    String table = "dist_fts_large";
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    for (int id = 0; id < 20; id++) {
      // Vary the beta frequency and the document length so every document has a distinct BM25
      // score: the global merge sorts on the score alone, and tied rows could be ordered either
      // way (tracked on the card).
      String body = "alpha" + " beta".repeat(id % 4 + 1) + " x".repeat(id % 5);
      spark.sql("INSERT INTO " + table + " VALUES (" + id + ", '" + body + "')");
    }
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");

    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "false");
    List<Row> baseline = spark.sql(query).collectAsList();
    spark.conf().set("spark.sql.lance.search.fts.distributed.enabled", "true");
    List<Row> distributed = spark.sql(query).collectAsList();

    assertEquals(baseline.size(), distributed.size(), "same number of rows");
    for (int i = 0; i < baseline.size(); i++) {
      assertEquals(baseline.get(i).getInt(0), distributed.get(i).getInt(0), "row " + i);
      assertEquals(
          baseline.get(i).getFloat(1), distributed.get(i).getFloat(1), 1e-6f, "score " + i);
    }
  }

  @Test
  void theSidecarServesTheStatisticsToANewPlanningInstance() {
    String table = "dist_fts_sidecar";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baseline = spark.sql(query).collectAsList();
    assertFalse(baseline.isEmpty(), "the namespace path should return hits");

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      // This test pins the per-query sidecar behaviour; the vocabulary export would answer the
      // statistics first and leave the per-query entries unused.
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "false");

      FtsStatsTestSupport.reset();
      List<Row> first = spark.sql(query).collectAsList();
      FtsStatsTestSupport.Snapshot written = FtsStatsTestSupport.snapshot();
      assertEquals(1, written.nativeLoads, "one native scan computes the statistics");
      assertTrue(written.sidecarWrites >= 1, "the statistics must be persisted");

      // A new driver: the in-memory plan cache is empty, the sidecar file is still there.
      FtsStatsTestSupport.reset();
      List<Row> second = spark.sql(query).collectAsList();
      FtsStatsTestSupport.Snapshot reread = FtsStatsTestSupport.snapshot();
      assertEquals(0, reread.nativeLoads, "the sidecar must replace the native statistics scan");
      assertTrue(reread.sidecarHits >= 1, "the new plan must read the sidecar entry");

      assertScoresMatch(baseline, first);
      assertScoresMatch(baseline, second);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void aDisabledSidecarStillAnswersTheQuery() {
    String table = "dist_fts_sidecar_off";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baseline = spark.sql(query).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "false");
      FtsStatsTestSupport.reset();

      List<Row> rows = spark.sql(query).collectAsList();

      FtsStatsTestSupport.Snapshot snapshot = FtsStatsTestSupport.snapshot();
      assertEquals(1, snapshot.nativeLoads, "statistics are still computed in memory");
      assertEquals(0, snapshot.sidecarMisses, "a disabled sidecar does not touch the store");
      assertEquals(0, snapshot.sidecarWrites, "a disabled sidecar does not write");
      assertScoresMatch(baseline, rows);
    } finally {
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theVocabularyAnswersNewQueriesWithoutANativeStatisticsScan() throws IOException {
    String table = "dist_fts_vocabulary";
    createTextTable(table);
    String firstQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";
    String secondQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'gamma delta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baselineFirst = spark.sql(firstQuery).collectAsList();
    List<Row> baselineSecond = spark.sql(secondQuery).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      FtsStatsTestSupport.reset();

      List<Row> first = spark.sql(firstQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterFirst = FtsStatsTestSupport.snapshot();
      // The first plan must answer from something already on disk: a corpus table written when the
      // index was built (14.0.3-internal.6 and later, for createIndex, optimize and the DDL
      // commit), or the driver export the connector writes itself when there is none.
      assertTrue(
          afterFirst.vocabularyBuiltHits + afterFirst.vocabularyExports >= 1,
          "the first plan answers from a built-time table or exports the vocabulary once");
      assertEquals(0, afterFirst.nativeLoads, "the first plan must not scan native statistics");
      if (afterFirst.vocabularyBuiltHits == 0) {
        assertTrue(hasVocabularyExport(table), "without a built-time table the export is written");
      }

      // A different query text cannot come from the in-process cache: it must be answered by the
      // exported vocabulary, without another native statistics scan.
      List<Row> second = spark.sql(secondQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterSecond = FtsStatsTestSupport.snapshot();
      assertEquals(0, afterSecond.nativeLoads, "a new query reads the persisted vocabulary");
      assertTrue(
          afterSecond.vocabularyHits + afterSecond.vocabularyBuiltHits >= 2,
          "both queries are answered from a persisted vocabulary");

      assertScoresMatch(baselineFirst, first);
      assertScoresMatch(baselineSecond, second);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void aRemovedVocabularyExportFallsBackToTheNativeStatistics() throws IOException {
    String table = "dist_fts_vocabulary_gone";
    createTextTable(table);
    String firstQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";
    String secondQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'gamma delta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baseline = spark.sql(secondQuery).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      FtsStatsTestSupport.reset();
      spark.sql(firstQuery).collectAsList();

      List<Path> exports = vocabularyExports(table);
      assertEquals(1, exports.size(), "one export per dataset version");
      Files.delete(exports.get(0));

      FtsStatsTestSupport.Snapshot before = FtsStatsTestSupport.snapshot();
      List<Row> second = spark.sql(secondQuery).collectAsList();
      FtsStatsTestSupport.Snapshot after = FtsStatsTestSupport.snapshot();

      assertEquals(
          1,
          after.vocabularyFallbacks - before.vocabularyFallbacks,
          "the missing export must be reported as a fallback");
      assertTrue(
          after.nativeLoads - before.nativeLoads >= 1,
          "the fallback computes the statistics natively");
      assertScoresMatch(baseline, second);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void aDisabledVocabularyKeepsTheNativeStatisticsPath() {
    String table = "dist_fts_vocabulary_off";
    createTextTable(table);
    String query =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baseline = spark.sql(query).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "false");
      FtsStatsTestSupport.reset();

      List<Row> rows = spark.sql(query).collectAsList();

      FtsStatsTestSupport.Snapshot snapshot = FtsStatsTestSupport.snapshot();
      assertEquals(1, snapshot.nativeLoads, "the per-query statistics path is still used");
      assertEquals(0, snapshot.vocabularyExports, "a disabled vocabulary writes nothing");
      assertEquals(0, snapshot.vocabularyHits, "a disabled vocabulary answers nothing");
      assertEquals(
          0,
          snapshot.vocabularyBuiltHits,
          "a disabled vocabulary never asks the index for a build-time table");
      assertScoresMatch(baseline, rows);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theBuildTimeVocabularyAnswersQueriesWithoutAnExport() {
    String table = "dist_fts_built_vocabulary";
    createTextTableRows(table);
    buildFtsIndexNatively(table);
    String firstQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";
    String secondQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'gamma delta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baselineFirst = spark.sql(firstQuery).collectAsList();
    List<Row> baselineSecond = spark.sql(secondQuery).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      FtsStatsTestSupport.reset();

      List<Row> first = spark.sql(firstQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterFirst = FtsStatsTestSupport.snapshot();
      assertEquals(1, afterFirst.vocabularyBuiltHits, "the index build persisted the table");
      assertEquals(
          0, afterFirst.vocabularyExports, "a build-time table needs no driver-side export");
      assertEquals(0, afterFirst.nativeLoads, "the build-time table answers the first query");

      List<Row> second = spark.sql(secondQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterSecond = FtsStatsTestSupport.snapshot();
      assertEquals(0, afterSecond.nativeLoads, "a new query needs no native statistics scan");
      assertEquals(1, afterSecond.vocabularyBuiltHits, "the table is resolved once per version");
      assertEquals(0, afterSecond.vocabularyExports, "nothing is exported");
      assertTrue(afterSecond.vocabularyHits >= 2, "both queries are answered from the table");

      assertScoresMatch(baselineFirst, first);
      assertScoresMatch(baselineSecond, second);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theDdlBuildTimeVocabularyAnswersQueriesWithoutAnExport() throws IOException {
    String table = "dist_fts_ddl_built_vocabulary";
    createTextTableRows(table);
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");

    try (Dataset dataset =
        Utils.openDatasetBuilder(LanceSparkReadOptions.from(locationOf(table))).build()) {
      assertNotNull(
          dataset.ftsCorpusStatsFile("body"),
          "the DDL segment commit must persist the corpus vocabulary in the index directory");
    }
    assertEquals(1, builtVocabularyTables(table).size(), "one build-time table is persisted");

    String firstQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";
    String secondQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'gamma delta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baselineFirst = spark.sql(firstQuery).collectAsList();
    List<Row> baselineSecond = spark.sql(secondQuery).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      FtsStatsTestSupport.reset();

      List<Row> first = spark.sql(firstQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterFirst = FtsStatsTestSupport.snapshot();
      assertEquals(1, afterFirst.vocabularyBuiltHits, "the DDL-built table is used");
      assertEquals(0, afterFirst.vocabularyExports, "the DDL-built table needs no export");
      assertEquals(0, afterFirst.nativeLoads, "the first query does not scan native statistics");

      List<Row> second = spark.sql(secondQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterSecond = FtsStatsTestSupport.snapshot();
      assertEquals(1, afterSecond.vocabularyBuiltHits, "the table is resolved once per version");
      assertEquals(0, afterSecond.vocabularyExports, "a new query still needs no export");
      assertEquals(0, afterSecond.nativeLoads, "a new query reads the persisted vocabulary");

      assertScoresMatch(baselineFirst, first);
      assertScoresMatch(baselineSecond, second);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void aDeletedBuildTimeVocabularyIsExportedLazily() throws IOException {
    String table = "dist_fts_built_vocabulary_gone";
    createTextTableRows(table);
    buildFtsIndexNatively(table);

    List<Path> built = builtVocabularyTables(table);
    assertEquals(1, built.size(), "the index build persists one corpus term table");
    Files.delete(built.get(0));

    String firstQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";
    String secondQuery =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'gamma delta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baselineFirst = spark.sql(firstQuery).collectAsList();
    List<Row> baselineSecond = spark.sql(secondQuery).collectAsList();

    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.SIDECAR_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      FtsStatsTestSupport.reset();

      List<Row> first = spark.sql(firstQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterFirst = FtsStatsTestSupport.snapshot();
      assertEquals(1, afterFirst.vocabularyBuiltMisses, "the removed table is a per-version miss");
      assertEquals(1, afterFirst.vocabularyExports, "the driver exports its own table instead");
      assertEquals(0, afterFirst.nativeLoads, "the export answers without a native scan");

      List<Row> second = spark.sql(secondQuery).collectAsList();
      FtsStatsTestSupport.Snapshot afterSecond = FtsStatsTestSupport.snapshot();
      assertEquals(0, afterSecond.nativeLoads, "the exported table keeps answering new queries");
      assertTrue(afterSecond.vocabularyHits >= 2, "both queries are answered from the export");

      assertScoresMatch(baselineFirst, first);
      assertScoresMatch(baselineSecond, second);
    } finally {
      spark.conf().set(DistributedFtsSettings.VOCABULARY_ENABLED_CONF, "true");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /** The corpus term tables the FTS index build persisted for this table. */
  private static List<Path> builtVocabularyTables(String table) throws IOException {
    try (Stream<Path> files = Files.walk(namespaceRoot)) {
      return files
          .filter(path -> path.getFileName() != null)
          .filter(path -> path.getFileName().toString().equals("corpus_stats.tdf"))
          .filter(path -> path.toString().contains("/_indices/"))
          .filter(path -> belongsToTable(path, table))
          .collect(Collectors.toList());
    }
  }

  private static boolean belongsToTable(Path path, String table) {
    for (Path component : path) {
      String name = component.toString();
      if (name.equals(table) || name.equals(table + ".lance")) {
        return true;
      }
    }
    return false;
  }

  /** Whether the vocabulary export of this table exists under the shared namespace root. */
  private static boolean hasVocabularyExport(String table) throws IOException {
    return !vocabularyExports(table).isEmpty();
  }

  private static List<Path> vocabularyExports(String table) throws IOException {
    try (Stream<Path> files = Files.walk(namespaceRoot)) {
      return files
          .filter(path -> path.toString().contains(table))
          .filter(path -> path.toString().endsWith(".tdf"))
          .collect(Collectors.toList());
    }
  }

  /** Compares the {@code (id, _score)} rows of the namespace and the distributed plan. */
  private static void assertScoresMatch(List<Row> expected, List<Row> actual) {
    assertEquals(expected.size(), actual.size(), "same number of rows");
    for (int i = 0; i < expected.size(); i++) {
      assertEquals(expected.get(i).getInt(0), actual.get(i).getInt(0), "row " + i);
      assertEquals(expected.get(i).getFloat(1), actual.get(i).getFloat(1), 1e-6f, "score " + i);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Deferred payload for SEARCH(...) (card #3343): the segment tasks return only `_score` and
  // `_rowid`, Spark ranks them globally, and the requested payload columns are fetched by row id
  // once for the k winners instead of once per segment task.
  // ---------------------------------------------------------------------------------------------

  private static final String DEFERRAL_MODE_CONF = "spark.sql.lance.search.payload.deferral.mode";
  private static final String FTS_AUTO_MIN_K_CONF =
      "spark.sql.lance.search.fts.payload.deferral.auto.min.k";
  private static final String FTS_AUTO_MAX_K_CONF =
      "spark.sql.lance.search.fts.payload.deferral.auto.max.k";

  /** Spark 3.4 table-valued functions do not support named arguments. */
  private void assumeSearchFunction() {
    Assumptions.assumeFalse(
        spark.version().startsWith("3.4."),
        "Spark 3.4 table-valued functions do not support named arguments");
  }

  /** The SEARCH table function as the benchmark harness calls it. */
  private static String searchTableSql(String table, int k, String... payloadColumns) {
    StringBuilder columns = new StringBuilder();
    for (String column : payloadColumns) {
      if (columns.length() > 0) {
        columns.append(", ");
      }
      columns.append('\'').append(column).append('\'');
    }
    return "SEARCH(table => '"
        + table
        + "', query => 'alpha beta', search_columns => array('body'), k => "
        + k
        + ", columns => array("
        + columns
        + "))";
  }

  /** The predicate form with the top-k directly above the scan, as the deferred rewrite expects. */
  private static String lanceMatchTopKSql(String table, int k) {
    return "SELECT id, `_score` FROM "
        + table
        + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT "
        + k;
  }

  /** The same top-k answered by the WHERE-clause form of the same query. */
  private static String lanceMatchSql(String table, int k) {
    return "SELECT id, `_score` FROM (SELECT id, `_score` FROM "
        + table
        + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT "
        + k
        + ") ORDER BY id";
  }

  /** The SEARCH table function topped with a stable order so a tie cannot decide the test. */
  private static String orderedSearchTableSql(String table, int k, String... payloadColumns) {
    return "SELECT id, `_score` FROM ("
        + searchTableSql(table, k, payloadColumns)
        + ") ORDER BY id";
  }

  /** The same SEARCH with the per-query deferral argument appended. */
  private static String searchTableSqlWithDeferral(
      String table, int k, String deferral, String... payloadColumns) {
    StringBuilder sql = new StringBuilder(searchTableSql(table, k, payloadColumns));
    sql.setLength(sql.length() - 1);
    return sql.append(", deferral => '").append(deferral).append("')").toString();
  }

  private static String orderedSearchTableSqlWithDeferral(
      String table, int k, String deferral, String... payloadColumns) {
    return "SELECT id, `_score` FROM ("
        + searchTableSqlWithDeferral(table, k, deferral, payloadColumns)
        + ") ORDER BY id";
  }

  private static String explain(String sql) {
    StringBuilder plan = new StringBuilder();
    for (Row row : spark.sql("EXPLAIN EXTENDED " + sql).collectAsList()) {
      plan.append(row.getString(0)).append('\n');
    }
    return plan.toString();
  }

  /** The batch scan node of an executed plan, or null when the plan has none. */
  private static BatchScanExec batchScanOf(SparkPlan plan) {
    if (plan instanceof BatchScanExec) {
      return (BatchScanExec) plan;
    }
    scala.collection.Iterator<SparkPlan> children = plan.children().iterator();
    while (children.hasNext()) {
      BatchScanExec found = batchScanOf(children.next());
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  /** The column names each FTS segment task reads, from the executed scan. */
  private static List<String> taskReadColumns(SparkPlan plan) {
    BatchScanExec batchScan = batchScanOf(plan);
    assertNotNull(batchScan, "the executed plan must contain a batch scan");
    assertTrue(
        batchScan.scan() instanceof LanceDistributedFtsScan,
        "the deferred plan must keep the segment-parallel FTS scan, but got "
            + batchScan.scan().getClass().getName());
    List<String> columns =
        new ArrayList<>(Arrays.asList(batchScan.scan().readSchema().fieldNames()));
    Collections.sort(columns);
    return columns;
  }

  /** {@code (id, _score)} rows compared after ordering by id, so tied scores cannot decide it. */
  private static void assertScoresMatchById(List<Row> expected, List<Row> actual) {
    List<Row> left = new ArrayList<>(expected);
    List<Row> right = new ArrayList<>(actual);
    left.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
    right.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
    assertEquals(left.size(), right.size(), "same number of rows");
    for (int i = 0; i < left.size(); i++) {
      assertEquals(left.get(i).getInt(0), right.get(i).getInt(0), "row " + i);
      assertEquals(left.get(i).getFloat(1), right.get(i).getFloat(1), 1e-6f, "score " + i);
    }
  }

  @Test
  void theSearchFunctionPlansTheDistributedFtsScan() {
    assumeSearchFunction();
    String table = "fts_tvf_plan";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().unset(DEFERRAL_MODE_CONF);
      String plan = explain(orderedSearchTableSql(table, 3, "id"));
      assertTrue(
          plan.contains("LanceDistributedFtsScan"),
          "SEARCH must ride the segment-parallel FTS scan:\n" + plan);
      assertFalse(
          plan.contains("LanceFetchPayload"),
          "k=3 is below the default window, so the payload stays fused:\n" + plan);
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void unsetSwitchPlansTheDistributedFtsScan() {
    assumeSearchFunction();
    String table = "fts_tvf_default";
    createTextTable(table);
    try {
      spark.conf().unset(DistributedFtsSettings.ENABLED_CONF);
      spark.conf().unset(DEFERRAL_MODE_CONF);
      String byDefault = explain(orderedSearchTableSql(table, 3, "id"));
      assertTrue(
          byDefault.contains("LanceDistributedFtsScan"),
          "an unset switch must prefer the segment-parallel FTS scan:\n" + byDefault);

      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
      String namespace = explain(orderedSearchTableSql(table, 3, "id"));
      assertFalse(
          namespace.contains("LanceDistributedFtsScan"),
          "an explicit false must keep the namespace path:\n" + namespace);
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(DistributedFtsSettings.ENABLED_CONF);
    }
  }

  @Test
  void theSearchFunctionMatchesTheLanceMatchPath() {
    assumeSearchFunction();
    String table = "fts_tvf_equivalent";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      assertScoresMatchById(
          spark.sql(lanceMatchSql(table, 10)).collectAsList(),
          spark.sql(orderedSearchTableSql(table, 10, "id")).collectAsList());
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theDeferredPayloadReturnsTheSameRowsForK10AndK100() {
    assumeSearchFunction();
    String table = "fts_tvf_deferred_equivalence";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      for (int k : new int[] {10, 100}) {
        spark.conf().set(DEFERRAL_MODE_CONF, "off");
        List<Row> fused = spark.sql(orderedSearchTableSql(table, k, "id")).collectAsList();
        assertFalse(fused.isEmpty(), "the fixture must return hits for k=" + k);

        spark.conf().set(DEFERRAL_MODE_CONF, "force");
        List<Row> deferred = spark.sql(orderedSearchTableSql(table, k, "id")).collectAsList();
        assertScoresMatchById(fused, deferred);

        assertTrue(
            explain(orderedSearchTableSql(table, k, "id")).contains("LanceFetchPayload"),
            "mode=force must defer the payload for k=" + k);
      }
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theDeferredPayloadScanReadsOnlyTheRankingColumns() {
    assumeSearchFunction();
    String table = "fts_tvf_deferred_scan";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "force");

      org.apache.spark.sql.Dataset<Row> rows = spark.sql(orderedSearchTableSql(table, 10, "id"));
      assertFalse(rows.collectAsList().isEmpty(), "the fixture must return hits");
      SparkPlan executed = rows.queryExecution().executedPlan();

      assertEquals(
          Arrays.asList("_rowid", "_score"),
          taskReadColumns(executed),
          "a deferred segment task must read the ranking columns only, not the payload");
      assertTrue(
          executed.toString().contains("LanceFetchPayload"),
          "the payload must be fetched after the global ranking:\n" + executed);
      assertFalse(
          executed.toString().contains("LanceSearchScan"),
          "the deferred plan must not fall back to the single-task namespace scan:\n" + executed);

      // Without the deferral the same query reads the payload inside every segment task.
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      org.apache.spark.sql.Dataset<Row> fused = spark.sql(orderedSearchTableSql(table, 10, "id"));
      fused.collectAsList();
      assertEquals(
          Arrays.asList("_score", "id"),
          taskReadColumns(fused.queryExecution().executedPlan()),
          "the fused plan keeps the payload column in the scan");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theDeferredPlanKeepsEverySegmentTask() {
    assumeSearchFunction();
    String table = "fts_tvf_deferred_segments";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      org.apache.spark.sql.Dataset<Row> fused = spark.sql(orderedSearchTableSql(table, 3, "id"));
      fused.collectAsList();
      int fusedTasks =
          ((LanceDistributedFtsScan) batchScanOf(fused.queryExecution().executedPlan()).scan())
              .planInputPartitions()
              .length;

      spark.conf().set(DEFERRAL_MODE_CONF, "force");
      org.apache.spark.sql.Dataset<Row> deferred = spark.sql(orderedSearchTableSql(table, 3, "id"));
      deferred.collectAsList();
      int deferredTasks =
          ((LanceDistributedFtsScan) batchScanOf(deferred.queryExecution().executedPlan()).scan())
              .planInputPartitions()
              .length;

      assertTrue(fusedTasks > 1, "the fixture must plan more than one segment task");
      assertEquals(
          fusedTasks,
          deferredTasks,
          "deferring the payload must not change the segment plan, only what a task returns");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void forceRejectsANonDeferrablePayloadColumn() {
    assumeSearchFunction();
    String table = "fts_tvf_deferred_nested";
    createNestedTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "force");
      String sql =
          "SELECT id, meta, `_score` FROM ("
              + searchTableSql(table, 10, "id", "meta")
              + ") ORDER BY id";
      Exception failure = assertThrows(Exception.class, () -> spark.sql(sql).collectAsList());
      assertTrue(
          getDeepMessage(failure).contains("cannot fetch payload column"),
          "force must say which column cannot be deferred, got: " + getDeepMessage(failure));
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void autoFallsBackToTheFusedPlanForANonDeferrablePayloadColumn() {
    assumeSearchFunction();
    String table = "fts_tvf_deferred_nested_auto";
    createNestedTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "auto");
      // Widen the k window around this query so the test isolates the unsupported-column fallback
      // from the window decision.
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "1");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "100");
      String sql =
          "SELECT id, meta, `_score` FROM ("
              + searchTableSql(table, 10, "id", "meta")
              + ") ORDER BY id";
      String plan = explain(sql);
      assertFalse(
          plan.contains("LanceFetchPayload"),
          "auto must keep the fused plan for a column that cannot be fetched by row id:\n" + plan);
      assertTrue(
          plan.contains("LanceDistributedFtsScan"),
          "the fused plan is still the segment-parallel scan:\n" + plan);
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void autoDefersThePayloadInsideTheKWindow() {
    assumeSearchFunction();
    String table = "fts_tvf_auto_window_inside";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "50");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "200");

      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      List<Row> fused = spark.sql(orderedSearchTableSql(table, 100, "id")).collectAsList();
      assertFalse(fused.isEmpty(), "the fixture must return hits for k=100");

      spark.conf().set(DEFERRAL_MODE_CONF, "auto");
      String sql = orderedSearchTableSql(table, 100, "id");
      String plan = explain(sql);
      assertTrue(
          plan.contains("LanceFetchPayload"),
          "k=100 is inside [50, 200], so auto must defer the payload:\n" + plan);
      assertScoresMatchById(fused, spark.sql(sql).collectAsList());
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void autoKeepsTheFusedPlanOutsideTheKWindow() {
    assumeSearchFunction();
    String table = "fts_tvf_auto_window_outside";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "auto");
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "50");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "200");
      for (int k : new int[] {10, 500}) {
        String plan = explain(orderedSearchTableSql(table, k, "id"));
        assertFalse(
            plan.contains("LanceFetchPayload"),
            "k=" + k + " is outside [50, 200], so auto must keep the fused plan:\n" + plan);
        assertTrue(
            plan.contains("LanceDistributedFtsScan"),
            "the fused plan is still the segment-parallel scan:\n" + plan);
      }
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void offAndForceIgnoreTheKWindow() {
    assumeSearchFunction();
    String table = "fts_tvf_auto_window_modes";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "50");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "200");

      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      assertFalse(
          explain(orderedSearchTableSql(table, 100, "id")).contains("LanceFetchPayload"),
          "mode=off must always keep the fused plan, even inside the window");

      spark.conf().set(DEFERRAL_MODE_CONF, "force");
      assertTrue(
          explain(orderedSearchTableSql(table, 10, "id")).contains("LanceFetchPayload"),
          "mode=force must always defer, even below the window");
      assertTrue(
          explain(orderedSearchTableSql(table, 2000, "id")).contains("LanceFetchPayload"),
          "mode=force must always defer, even above the window");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void autoRejectsAWindowWhoseBoundsAreInverted() {
    assumeSearchFunction();
    String table = "fts_tvf_auto_window_invalid";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "auto");
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "200");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "50");
      // A real query surfaces the planning error; EXPLAIN EXTENDED would only print the plan.
      Exception failure =
          assertThrows(
              Exception.class,
              () -> spark.sql(orderedSearchTableSql(table, 100, "id")).collectAsList());
      assertTrue(
          getDeepMessage(failure).contains(FTS_AUTO_MIN_K_CONF),
          "the error must name the inverted window conf, got: " + getDeepMessage(failure));
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void theDefaultWindowDefersK100AndFusesK10AndK2000() {
    assumeSearchFunction();
    String table = "fts_tvf_auto_window_default";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "auto");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      for (int k : new int[] {10, 2000}) {
        assertFalse(
            explain(orderedSearchTableSql(table, k, "id")).contains("LanceFetchPayload"),
            "the default window keeps k=" + k + " on the fused plan");
      }
      assertTrue(
          explain(orderedSearchTableSql(table, 100, "id")).contains("LanceFetchPayload"),
          "the default window defers k=100");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  /**
   * With no session setting and no per-query argument, {@code SEARCH} defaults to {@code auto} over
   * its calibrated window; an explicit {@code off} still restores the fused plan.
   */
  @Test
  void searchDefaultsToTheAutoWindowWithoutAnExplicitMode() {
    assumeSearchFunction();
    String table = "fts_tvf_default_auto";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().unset(DEFERRAL_MODE_CONF);
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);

      for (int k : new int[] {10, 2000}) {
        assertFalse(
            explain(orderedSearchTableSql(table, k, "id")).contains("LanceFetchPayload"),
            "an unset switch keeps SEARCH fused outside the window for k=" + k);
      }
      assertTrue(
          explain(orderedSearchTableSql(table, 100, "id")).contains("LanceFetchPayload"),
          "an unset switch must default SEARCH to auto inside the window for k=100");

      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      assertFalse(
          explain(orderedSearchTableSql(table, 100, "id")).contains("LanceFetchPayload"),
          "an explicit mode=off must win over the SEARCH default");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void deferralArgumentOverridesTheSessionMode() {
    assumeSearchFunction();
    String table = "fts_tvf_deferral_arg_priority";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "50");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "200");

      // The session says off; the query says force, even below the window.
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      assertTrue(
          explain(orderedSearchTableSqlWithDeferral(table, 10, "force", "id"))
              .contains("LanceFetchPayload"),
          "deferral => 'force' must win over the session mode=off");

      // The session says force; the query says off.
      spark.conf().set(DEFERRAL_MODE_CONF, "force");
      assertFalse(
          explain(orderedSearchTableSqlWithDeferral(table, 100, "off", "id"))
              .contains("LanceFetchPayload"),
          "deferral => 'off' must win over the session mode=force");

      // The argument is case-insensitive.
      assertTrue(
          explain(orderedSearchTableSqlWithDeferral(table, 100, "FORCE", "id"))
              .contains("LanceFetchPayload"),
          "deferral values are case-insensitive");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void deferralArgumentAutoUsesTheKWindowOverAForceSession() {
    assumeSearchFunction();
    String table = "fts_tvf_deferral_arg_auto";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "force");
      spark.conf().set(FTS_AUTO_MIN_K_CONF, "50");
      spark.conf().set(FTS_AUTO_MAX_K_CONF, "200");
      assertFalse(
          explain(orderedSearchTableSqlWithDeferral(table, 10, "auto", "id"))
              .contains("LanceFetchPayload"),
          "deferral => 'auto' must follow the window, not the force session, for k=10");
      assertTrue(
          explain(orderedSearchTableSqlWithDeferral(table, 100, "auto", "id"))
              .contains("LanceFetchPayload"),
          "deferral => 'auto' must defer for k=100 inside the window");
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset(FTS_AUTO_MIN_K_CONF);
      spark.conf().unset(FTS_AUTO_MAX_K_CONF);
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void invalidDeferralArgumentIsRejected() {
    assumeSearchFunction();
    String table = "fts_tvf_deferral_arg_invalid";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      Exception failure =
          assertThrows(
              Exception.class,
              () ->
                  spark
                      .sql(orderedSearchTableSqlWithDeferral(table, 10, "sometimes", "id"))
                      .collectAsList());
      String message = getDeepMessage(failure);
      assertTrue(
          message.contains("deferral") && message.contains("off, auto or force"),
          "an unknown deferral value must name the parameter and the allowed values, got: "
              + message);
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void deferralArgumentForceRejectsAFusedOnlyShape() {
    assumeSearchFunction();
    String table = "fts_tvf_deferral_arg_force_fused";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
      Exception failure =
          assertThrows(
              Exception.class,
              () ->
                  spark
                      .sql(orderedSearchTableSqlWithDeferral(table, 10, "force", "id"))
                      .collectAsList());
      assertTrue(
          getDeepMessage(failure).contains("cannot defer the SEARCH payload"),
          "deferral => 'force' must fail on a shape that cannot run the segment-parallel scan, "
              + "got: "
              + getDeepMessage(failure));
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void fetchTasksConfSplitsTheFetchWithoutChangingTheRows() {
    assumeSearchFunction();
    String table = "fts_tvf_fetch_tasks";
    createTextTable(table);
    try {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      List<Row> fused = spark.sql(orderedSearchTableSql(table, 100, "id")).collectAsList();
      assertFalse(fused.isEmpty(), "the fixture must return hits");

      spark.conf().set(DEFERRAL_MODE_CONF, "force");
      spark.conf().set("spark.sql.lance.search.payload.deferral.fetch.tasks", "8");
      String sql = orderedSearchTableSql(table, 100, "id");
      String plan = explain(sql);
      assertTrue(
          plan.contains("fetchTasks=8"),
          "the fetch node must carry the configured partition count:\n" + plan);
      List<Row> eight = spark.sql(sql).collectAsList();
      assertScoresMatchById(fused, eight);
      // The ordered wrapper above sorts by id; the raw SEARCH must still come back in score order.
      List<Row> ranked =
          spark
              .sql("SELECT id, `_score` FROM (" + searchTableSql(table, 100, "id") + ")")
              .collectAsList();
      for (int i = 1; i < ranked.size(); i++) {
        assertTrue(
            ranked.get(i - 1).getFloat(1) >= ranked.get(i).getFloat(1),
            "the post-fetch sort must restore descending score order at row " + i);
      }

      // The same query on one fetch task must return the same rows.
      spark.conf().set("spark.sql.lance.search.payload.deferral.fetch.tasks", "1");
      assertScoresMatchById(eight, spark.sql(sql).collectAsList());
    } finally {
      spark.conf().set(DEFERRAL_MODE_CONF, "off");
      spark.conf().unset("spark.sql.lance.search.payload.deferral.fetch.tasks");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  private static String getDeepMessage(Throwable error) {
    Throwable current = error;
    StringBuilder message = new StringBuilder();
    while (current != null) {
      if (current.getMessage() != null) {
        message.append(current.getMessage()).append('\n');
      }
      current = current.getCause();
    }
    return message.toString();
  }

  private void createNestedTextTable(String table) {
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, body STRING, meta STRUCT<a: INT, b: STRING>) USING lance");
    for (int id = 0; id < 6; id++) {
      spark.sql(
          "INSERT INTO "
              + table
              + " VALUES ("
              + id
              + ", 'alpha beta', named_struct('a', "
              + id
              + ", 'b', 'x'))");
    }
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");
  }

  /** Metrics of every plan node, flattened; the scan node carries the FTS counters. */
  private static String scanMetrics(org.apache.spark.sql.execution.SparkPlan plan) {
    StringBuilder all = new StringBuilder(plan.metrics().toString());
    scala.collection.Iterator<org.apache.spark.sql.execution.SparkPlan> children =
        plan.children().iterator();
    while (children.hasNext()) {
      all.append(scanMetrics(children.next()));
    }
    return all.toString();
  }

  private void createTextTable(String table) {
    createTextTableRows(table);
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");
  }

  /** The same corpus without an index, so a test can build the FTS index natively. */
  private void createTextTableRows(String table) {
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    List<String> docs =
        java.util.Arrays.asList(
            "alpha beta",
            "alpha beta gamma",
            "alpha beta gamma delta",
            "alpha beta alpha",
            "beta gamma",
            "alpha delta epsilon");
    for (int id = 0; id < docs.size(); id++) {
      spark.sql("INSERT INTO " + table + " VALUES (" + id + ", '" + docs.get(id) + "')");
    }
  }

  /**
   * Builds the FTS index through the native {@code Dataset.createIndex} path, which persists the
   * corpus term table inside the index directory. The Spark DDL path commits pre-built segments
   * through {@code commitExistingIndexSegments}; internal.6 and later persist the same table there.
   */
  private static void buildFtsIndexNatively(String table) {
    String location = locationOf(table);
    ScalarIndexParams scalarParams = ScalarIndexParams.create("inverted", NATIVE_FTS_OPTIONS);
    IndexParams indexParams = IndexParams.builder().setScalarIndexParams(scalarParams).build();
    try (Dataset dataset = Dataset.open(location)) {
      dataset.createIndex(
          IndexOptions.builder(
                  java.util.Collections.singletonList("body"), IndexType.INVERTED, indexParams)
              .withIndexName("fts_body")
              .build());
    }
  }

  /**
   * One insert with a rising "beta" frequency. Every row ends up with its own BM25 score, so a
   * top-k comparison cannot be undone by a tie at the boundary.
   */
  private void insertTextRows(String table, int rows) {
    StringBuilder values = new StringBuilder();
    for (int id = 0; id < rows; id++) {
      if (values.length() > 0) {
        values.append(", ");
      }
      values.append('(').append(id).append(", 'alpha").append(" beta".repeat(id + 1)).append("')");
    }
    spark.sql("INSERT INTO " + table + " VALUES " + values);
  }

  /**
   * Runs the planned segment tasks the way Spark runs them, then applies the global top-k merge.
   */
  private static List<Row> readPartitions(
      LanceDistributedFtsScan scan, InputPartition[] partitions, int k) throws IOException {
    PartitionReaderFactory factory = scan.createReaderFactory();
    List<Row> rows = new ArrayList<>();
    for (InputPartition partition : partitions) {
      try (PartitionReader<ColumnarBatch> reader = factory.createColumnarReader(partition)) {
        while (reader.next()) {
          ColumnarBatch batch = reader.get();
          for (int row = 0; row < batch.numRows(); row++) {
            rows.add(RowFactory.create(batch.column(0).getInt(row), batch.column(1).getFloat(row)));
          }
        }
      }
    }
    rows.sort((left, right) -> Float.compare(right.getFloat(1), left.getFloat(1)));
    return new ArrayList<>(rows.subList(0, Math.min(k, rows.size())));
  }

  private static String locationOf(String table) {
    List<Row> rows =
        spark.sql("DESCRIBE EXTENDED " + table).filter("col_name = 'Location'").collectAsList();
    assertFalse(rows.isEmpty(), "DESCRIBE EXTENDED must report the table location");
    return rows.get(0).getString(1);
  }

  /** The distributed scan for {@code table}, as the planner would build it. */
  private static LanceDistributedFtsScan scanOf(String table) {
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(locationOf(table));
    StructType outputSchema =
        new StructType().add("id", DataTypes.IntegerType).add("_score", DataTypes.FloatType);
    FullTextQuery.MatchQuery match =
        (FullTextQuery.MatchQuery) FullTextQuery.match("alpha beta", "body");
    return new LanceDistributedFtsScan(outputSchema, readOptions, Collections.emptyMap(), match, 3);
  }

  /**
   * Planning fixes the version, the segment list, the fragment scope and the corpus statistics from
   * one snapshot, so the tasks must read that same snapshot. A commit that lands between planning
   * and execution (here: deleting the current best hit) must not leak into the planned search.
   */
  @Test
  void aPlannedSearchKeepsTheVersionItPlannedAgainst() throws Exception {
    String table = "dist_fts_pinned";
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    insertTextRows(table, 6);
    spark.sql(
        "ALTER TABLE "
            + table
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");

    String querySql =
        "SELECT id, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> plannedTopK = spark.sql(querySql).collectAsList();
    assertEquals(3, plannedTopK.size(), "the fixture must have at least three hits");

    // Plan against the version the namespace path just answered from.
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(locationOf(table));
    Map<String, String> initialStorageOptions = Collections.singletonMap("aws_region", "us-east-1");
    StructType outputSchema =
        new StructType().add("id", DataTypes.IntegerType).add("_score", DataTypes.FloatType);
    FullTextQuery.MatchQuery match =
        (FullTextQuery.MatchQuery) FullTextQuery.match("alpha beta", "body");
    LanceDistributedFtsScan scan =
        new LanceDistributedFtsScan(outputSchema, readOptions, initialStorageOptions, match, 3);

    long plannedVersion;
    try (Dataset dataset =
        Utils.openDatasetBuilder(readOptions)
            .initialStorageOptions(initialStorageOptions)
            .build()) {
      plannedVersion = dataset.getVersion().getId();
    }
    InputPartition[] partitions = scan.planInputPartitions();
    assertTrue(partitions.length > 0, "the indexed table must plan at least one segment task");
    for (InputPartition partition : partitions) {
      LanceDistributedFtsInputPartition ftsPartition =
          (LanceDistributedFtsInputPartition) partition;
      LanceRef pinnedRef = ftsPartition.getReadOptions().getRef();
      assertNotNull(pinnedRef, "the planned task must carry a pinned ref");
      assertTrue(
          pinnedRef.getVersionNumber().isPresent(),
          "every task must be pinned to the version the planning read");
      assertEquals(
          plannedVersion,
          pinnedRef.getVersionNumber().get().longValue(),
          "every task must open the snapshot the planning read");
      assertEquals(
          initialStorageOptions,
          ftsPartition.getInitialStorageOptions(),
          "the driver's storage options must ride along instead of being resolved again");
    }

    // A concurrent commit that removes the current best hit from a planned fragment.
    int removed = plannedTopK.get(0).getInt(0);
    try (Dataset dataset =
        Utils.openDatasetBuilder(readOptions)
            .initialStorageOptions(initialStorageOptions)
            .build()) {
      dataset.delete("id = " + removed);
    }

    List<Row> plannedRows = readPartitions(scan, partitions, 3);
    assertEquals(plannedTopK, plannedRows, "the planned search must ignore the later commit");
    assertTrue(
        plannedRows.stream().anyMatch(row -> row.getInt(0) == removed),
        "the deleted row must still be returned by a plan made before the delete");

    // A plan made after the commit does move with it, which is what makes the check above
    // meaningful instead of a no-op.
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> afterCommitBaseline = spark.sql(querySql).collectAsList();
    assertFalse(
        plannedTopK.equals(afterCommitBaseline),
        "the delete must change the top-k: " + afterCommitBaseline);
    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    LanceDistributedFtsScan replanned =
        new LanceDistributedFtsScan(outputSchema, readOptions, initialStorageOptions, match, 3);
    assertEquals(
        afterCommitBaseline,
        readPartitions(replanned, replanned.planInputPartitions(), 3),
        "a fresh plan must read the committed version");
  }

  @Test
  void distributedFtsReturnsTheSelectedRowId() {
    String table = "dist_fts_rowid";
    createTextTable(table);
    String query =
        "SELECT id, `_rowid`, `_score` FROM "
            + table
            + " WHERE lance_match(body, 'alpha beta') ORDER BY `_score` DESC LIMIT 3";

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    List<Row> baseline = spark.sql(query).collectAsList();
    assertFalse(baseline.isEmpty(), "the namespace path should return hits");

    spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
    String plan = spark.sql("EXPLAIN " + query).collectAsList().toString();
    assertTrue(
        plan.contains("LanceDistributedFtsScan"),
        "a rowid projection must keep the distributed plan:\n" + plan);
    List<Row> distributed = spark.sql(query).collectAsList();

    assertEquals(baseline.size(), distributed.size(), "same number of rows");
    for (int i = 0; i < baseline.size(); i++) {
      assertEquals(baseline.get(i).getInt(0), distributed.get(i).getInt(0), "row " + i);
      assertEquals(baseline.get(i).getLong(1), distributed.get(i).getLong(1), "rowid " + i);
      assertEquals(
          baseline.get(i).getFloat(2), distributed.get(i).getFloat(2), 1e-6f, "score " + i);
    }
  }

  @Test
  void partialCoverageKeepsBothEntrypointsFusedWithoutLosingAppendedRows() {
    assumeSearchFunction();
    String table = "fts_partial_fallback";
    createTextTable(table);
    try {
      spark.sql("INSERT INTO " + table + " VALUES (99, 'alpha beta beta beta')");
      spark.conf().set(DEFERRAL_CONF, "auto");
      for (int k : new int[] {10, 100, 2000}) {
        for (String sql :
            new String[] {lanceMatchTopKSql(table, k), orderedSearchTableSql(table, k, "id")}) {
          spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
          List<Row> baseline = spark.sql(sql).collectAsList();
          assertTrue(
              baseline.stream().anyMatch(row -> row.getInt(0) == 99),
              "the native fallback must include the unindexed fragment");
          spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
          String plan = explain(sql);
          assertFalse(plan.contains("LanceDistributedFtsScan"), plan);
          assertFalse(plan.contains("LanceFetchPayload"), plan);
          assertTrue(plan.contains("FTS fallback:"), plan);
          org.apache.spark.sql.Dataset<Row> fallback = spark.sql(sql);
          BatchScanExec scan = batchScanOf(fallback.queryExecution().executedPlan());
          LanceSearchInputPartition partition =
              (LanceSearchInputPartition) scan.scan().toBatch().planInputPartitions()[0];
          assertEquals(k, partition.getQuery().getK().intValue(), "fallback preserves top-k");
          assertNotNull(partition.getQuery().getVersion(), "fallback pins coverage snapshot");
          assertScoresMatchById(baseline, fallback.collectAsList());
        }
      }
      spark.conf().set(DEFERRAL_CONF, "force");
      for (String sql :
          new String[] {lanceMatchTopKSql(table, 100), orderedSearchTableSql(table, 100, "id")}) {
        Exception error = assertThrows(Exception.class, () -> spark.sql(sql).collectAsList());
        assertTrue(error.toString().contains("cover"), error.toString());
        assertFalse(error.toString().contains("missing snapshot"), error.toString());
      }
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
      spark.sql("DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void partialCoverageWithoutQueryTableKeepsTheLocalFtsSnapshot() {
    String table = "fts_partial_local";
    createTextTable(table);
    try {
      spark.sql("INSERT INTO " + table + " VALUES (99, 'alpha beta beta beta')");
      String uri = locationOf(table);
      String queryJson =
          FullTextQueryUtils.fullTextQueryToString(FullTextQuery.match("alpha beta", "body"));
      for (int k : new int[] {10, 100, 2000}) {
        spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
        List<Row> baseline =
            spark
                .read()
                .format("lance")
                .option(LanceSparkReadOptions.CONFIG_FULL_TEXT_QUERY, queryJson)
                .load(uri)
                .selectExpr("id", "_score")
                .orderBy(desc("_score"))
                .limit(k)
                .collectAsList();
        assertTrue(baseline.stream().anyMatch(row -> row.getInt(0) == 99));
        spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
        org.apache.spark.sql.Dataset<Row> fallback =
            spark
                .read()
                .format("lance")
                .option(LanceSparkReadOptions.CONFIG_FULL_TEXT_QUERY, queryJson)
                .load(uri)
                .selectExpr("id", "_score")
                .orderBy(desc("_score"))
                .limit(k);
        BatchScanExec scan = batchScanOf(fallback.queryExecution().executedPlan());
        assertTrue(scan.scan() instanceof LanceScan, scan.toString());
        for (InputPartition partition : scan.scan().toBatch().planInputPartitions()) {
          assertTrue(
              ((LanceInputPartition) partition)
                  .getReadOptions()
                  .getRef()
                  .getVersionNumber()
                  .isPresent(),
              "the local fallback also pins coverage and execution together");
        }
        assertScoresMatchById(baseline, fallback.collectAsList());
      }
    } finally {
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
      spark.sql("DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void fullCoverageEligibilityStaysPinnedAcrossAppend() {
    assumeSearchFunction();
    try {
      for (boolean search : new boolean[] {true, false}) {
        String table = "fts_eligibility_pin_" + search;
        createTextTable(table);
        try {
          String sql =
              search ? orderedSearchTableSql(table, 100, "id") : lanceMatchTopKSql(table, 100);
          spark.conf().set(DEFERRAL_CONF, "auto");
          spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
          List<Row> expected = spark.sql(sql).collectAsList();
          spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
          org.apache.spark.sql.Dataset<Row> planned = spark.sql(sql);
          if (search) {
            // SEARCH decides deferral in analysis, before physical scan construction.
            planned.queryExecution().analyzed();
          } else {
            planned.queryExecution().optimizedPlan();
          }
          spark.sql("INSERT INTO " + table + " VALUES (99, 'alpha beta beta beta')");
          assertScoresMatchById(expected, planned.collectAsList());
          String physical = planned.queryExecution().executedPlan().toString();
          assertTrue(physical.contains("LanceFetchPayload"), physical);
          assertTrue(physical.contains("LanceDistributedFtsScan"), physical);
          assertFalse(
              planned.collectAsList().stream().anyMatch(row -> row.getInt(0) == 99),
              "the append must not invalidate a completed full-coverage decision");
        } finally {
          spark.sql("DROP TABLE IF EXISTS " + table);
        }
      }
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
    }
  }

  @Test
  void emptyFtsTableKeepsBothEntrypointsFused() {
    assumeSearchFunction();
    String table = "fts_empty_fallback";
    spark.sql("CREATE TABLE " + table + " (id INT, body STRING) USING lance");
    try {
      spark.conf().set(DEFERRAL_CONF, "auto");
      for (int k : new int[] {10, 100, 2000}) {
        for (String sql :
            new String[] {lanceMatchTopKSql(table, k), orderedSearchTableSql(table, k, "id")}) {
          spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
          String plan = explain(sql);
          assertFalse(plan.contains("LanceFetchPayload"), plan);
          assertTrue(spark.sql(sql).collectAsList().isEmpty(), sql);
          spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
          assertTrue(spark.sql(sql).collectAsList().isEmpty(), sql);
        }
      }
      spark.conf().set(DEFERRAL_CONF, "force");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "true");
      for (String sql :
          new String[] {lanceMatchTopKSql(table, 100), orderedSearchTableSql(table, 100, "id")}) {
        Exception error = assertThrows(Exception.class, () -> spark.sql(sql).collectAsList());
        assertTrue(error.toString().contains("empty"), error.toString());
        assertFalse(error.toString().contains("missing snapshot"), error.toString());
      }
    } finally {
      spark.conf().set(DEFERRAL_CONF, "off");
      spark.conf().set(DistributedFtsSettings.ENABLED_CONF, "false");
      spark.sql("DROP TABLE IF EXISTS " + table);
    }
  }

  @Test
  void aPartialIndexIsRejected() throws Exception {
    String uri = tempDir.resolve("partial_fts.lance").toUri().toString();
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      org.apache.arrow.vector.types.pojo.Schema arrowSchema =
          new org.apache.arrow.vector.types.pojo.Schema(
              java.util.Arrays.asList(
                  Field.nullable("id", new ArrowType.Int(32, true)),
                  Field.nullable("body", ArrowType.Utf8.INSTANCE)),
              null);
      List<String> docs =
          java.util.Arrays.asList("alpha beta", "alpha gamma", "beta delta", "alpha epsilon");
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator)) {
        IntVector ids = (IntVector) root.getVector("id");
        VarCharVector body = (VarCharVector) root.getVector("body");
        ids.allocateNew(docs.size());
        body.allocateNew();
        for (int i = 0; i < docs.size(); i++) {
          ids.setSafe(i, i);
          body.setSafe(i, docs.get(i).getBytes(StandardCharsets.UTF_8));
        }
        root.setRowCount(docs.size());
        try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
          writer.start();
          writer.writeBatch();
          writer.end();
        }
      }

      ScalarIndexParams scalarParams =
          ScalarIndexParams.create(
              "inverted",
              "{\"base_tokenizer\":\"simple\",\"language\":\"English\",\"with_position\":true}");
      IndexParams indexParams = IndexParams.builder().setScalarIndexParams(scalarParams).build();

      try (ArrowStreamReader reader =
              new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), allocator);
          ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
        Data.exportArrayStream(allocator, reader, stream);
        WriteParams writeParams =
            new WriteParams.Builder()
                .withMode(WriteParams.WriteMode.CREATE)
                .withMaxRowsPerFile(2)
                .build();
        try (Dataset dataset = Dataset.create(allocator, stream, uri, writeParams)) {
          assertEquals(2, dataset.getFragments().size(), "two fragments expected");
          Index segment =
              dataset.createIndex(
                  IndexOptions.builder(
                          java.util.Collections.singletonList("body"),
                          IndexType.INVERTED,
                          indexParams)
                      .withFragmentIds(java.util.Collections.singletonList(0))
                      .withIndexName("fts_body")
                      .build());
          dataset.commitExistingIndexSegments(
              "fts_body", "body", java.util.Collections.singletonList(segment));
        }
      }
    }

    StructType outputSchema =
        new StructType()
            .add("id", DataTypes.IntegerType)
            .add("body", DataTypes.StringType)
            .add("_score", DataTypes.FloatType);
    LanceSparkReadOptions readOptions = LanceSparkReadOptions.from(uri);
    FullTextQuery.MatchQuery query =
        (FullTextQuery.MatchQuery) FullTextQuery.match("alpha", "body");
    LanceDistributedFtsScan scan =
        new LanceDistributedFtsScan(outputSchema, readOptions, Collections.emptyMap(), query, 3);

    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, scan::planInputPartitions);
    assertTrue(error.getMessage().contains("cover every fragment"), error.getMessage());
  }
}
