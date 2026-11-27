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

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
