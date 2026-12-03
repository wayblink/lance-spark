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

import org.lance.ipc.FullTextQuery;
import org.lance.namespace.DirectoryNamespace;
import org.lance.namespace.model.QueryTableRequest;
import org.lance.namespace.model.QueryTableResponse;
import org.lance.spark.LanceConstant;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.read.BaseFtsCatalogOnlyNamespaceTest.CatalogOnlyNamespace;
import org.lance.spark.search.LanceSearchInputPartition;
import org.lance.spark.utils.FullTextQueryUtils;
import org.lance.spark.utils.Utils;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.util.ByteArrayReadableSeekableByteChannel;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.CatalogPlugin;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.NullOrdering;
import org.apache.spark.sql.connector.expressions.SortDirection;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Local probe for the three premises card #3263 must settle before it plans FTS
 * candidate-by-candidate ranking (see #3282):
 *
 * <ul>
 *   <li>U1: does the namespace {@code queryTable} FTS endpoint expose a stable total order, and
 *       does {@code k}/{@code offset} page over it exactly?
 *   <li>U2: is a single-column {@code lance_match} top-k (pushed as {@code k}) exact against the
 *       full match set, including ties, fuzziness and phrase+slop?
 *   <li>U3: when no top-N can be pushed, does Spark keep its global Sort/Limit (so a per-shard
 *       candidate hint cannot silently truncate the result)?
 * </ul>
 *
 * <p>Every test prints {@code PROBE| ...} evidence lines that the #3282 report quotes; the
 * assertions pin the observed behaviour so a rerun detects drift. This is a probe, not a shipped
 * contract: it is not merged into {@code dev}.
 */
public abstract class BaseFtsPrerequisiteProbeTest {

  private static final String NS_CATALOG = "probe_fts_ns";
  private static final String LOCAL_CATALOG = "probe_fts_local";
  private static final String FTS_INDEX_OPTIONS =
      "base_tokenizer='simple', language='English', max_token_length=40, lower_case=true, "
          + "stem=false, remove_stop_words=false, ascii_folding=false, with_position=true";

  private static SparkSession spark;
  private static Path namespaceRoot;

  @TempDir static Path tempDir;

  private final List<String> probeLines = new CopyOnWriteArrayList<>();

  @BeforeAll
  static void startSpark() throws IOException {
    namespaceRoot = tempDir.resolve("nsroot");
    Files.createDirectories(namespaceRoot);
    spark =
        SparkSession.builder()
            .appName("lance-fts-prerequisite-probe")
            .master("local[4]")
            .config(
                "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
            .config("spark.sql.adaptive.enabled", "false")
            // lance_match/lance_match_phrase are FunctionCatalog entries of the Lance catalog, so
            // the
            // session's default catalog has to be one of them for unqualified resolution.
            .config("spark.sql.defaultCatalog", NS_CATALOG)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.catalog." + NS_CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.catalog." + NS_CATALOG + ".impl",
                RecordingDirectoryNamespace.class.getName())
            .config("spark.sql.catalog." + NS_CATALOG + ".root", namespaceRoot.toString())
            .config("spark.sql.catalog." + NS_CATALOG + ".single_level_ns", "true")
            .config(
                "spark.sql.catalog." + LOCAL_CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config(
                "spark.sql.catalog." + LOCAL_CATALOG + ".impl",
                CatalogOnlyNamespace.class.getName())
            .config("spark.sql.catalog." + LOCAL_CATALOG + ".root", namespaceRoot.toString())
            .config("spark.sql.catalog." + LOCAL_CATALOG + ".single_level_ns", "true")
            // The probes measure the namespace queryTable path, which is no longer the default.
            .config("spark.sql.lance.search.fts.distributed.enabled", "false")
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

  // ────────────────────────────────────────────────────────────────────────────
  // U1 — namespace queryTable offset paging
  // ────────────────────────────────────────────────────────────────────────────

  /**
   * Drive {@code queryTable} directly (bypassing Spark) with page sizes 1/2/3/7 and every offset,
   * and compare each sweep with one full-result call. The Spark path cannot reach this: it only
   * pushes {@code offset} for single-fragment datasets (see {@link
   * LanceScanBuilder#pushOffset(int)}), so this is the only way to test the server contract.
   */
  @Test
  public void u1QueryTableOffsetPagingWithTies() throws Exception {
    probeLines.clear();
    RecordingDirectoryNamespace.reset();

    List<String> bodies = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      bodies.add("alpha beta"); // 20 identical-score rows: ties are the interesting case
    }
    for (int i = 0; i < 5; i++) {
      bodies.add("alpha alpha alpha beta"); // higher tf -> higher score
    }
    for (int i = 0; i < 5; i++) {
      bodies.add("gamma delta"); // does not match 'alpha'
    }
    String table = createFtsTable(NS_CATALOG, "u1_paging_ties", bodies, false);
    QueryTableRequest template = captureSparkRequest(table);
    assertNotNull(
        RecordingDirectoryNamespace.lastInitializeProperties(),
        "the catalog must have initialized the namespace once");
    int total = 25;
    probe("U1-ties query=%s", template.getFullTextQuery());

    DirectoryNamespace direct =
        newDirectNamespace(RecordingDirectoryNamespace.lastInitializeProperties());
    try {
      List<List<Integer>> baselines = new ArrayList<>();
      for (int run = 0; run < 3; run++) {
        baselines.add(queryIds(query(direct, template, 1000, null, false)));
      }
      List<Integer> baseline = baselines.get(0);
      probe(
          "U1-ties baseline rows=%d distinctScores=%s ids=%s",
          baseline.size(),
          new ArrayList<>(
              new java.util.LinkedHashSet<>(
                  queryScores(query(direct, template, 1000, null, false)))),
          baseline);
      probe(
          "U1-ties baseline repeatable across 3 calls: %s",
          baselines.get(1).equals(baseline) && baselines.get(2).equals(baseline));
      probe("U1-ties three baseline id orders: %s", baselines);
      assertEquals(total, baseline.size(), "k=1000 must return every match");

      // k semantics: this is the continuation contract B depends on.
      Map<Integer, Integer> kRows = new LinkedHashMap<>();
      for (int k : new int[] {0, 1, 24, 25, 26, 1000, Integer.MAX_VALUE}) {
        List<Integer> ids = queryIds(query(direct, template, k, null, false));
        kRows.put(k, ids.size());
      }
      probe("U1-ties k -> row counts: %s", kRows);
      assertEquals(Integer.valueOf(1), kRows.get(1), "k=1 is one row");
      assertEquals(Integer.valueOf(24), kRows.get(24), "k=24 is 24 rows");
      assertEquals(Integer.valueOf(25), kRows.get(25), "k=25 is all rows");
      assertEquals(Integer.valueOf(25), kRows.get(26), "k>N is capped to N");
      assertEquals(Integer.valueOf(25), kRows.get(Integer.MAX_VALUE), "k=MAX is capped to N");
      assertEquals(
          Integer.valueOf(25),
          kRows.get(0),
          "k=0 means 'no limit' on this endpoint, not 'zero rows' — a bounded reader must never "
              + "send 0 by accident");

      // offset semantics: page size counted from offset, out-of-range is empty, negative errors.
      Map<Integer, Integer> offsetRows = new TreeMap<>();
      for (int offset : new int[] {0, 1, 24, 25, 26, 1000}) {
        offsetRows.put(offset, queryIds(query(direct, template, 10, offset, false)).size());
      }
      probe("U1-ties offset (k=10) -> row counts: %s", offsetRows);
      assertEquals(Integer.valueOf(10), offsetRows.get(0));
      assertEquals(Integer.valueOf(10), offsetRows.get(1));
      assertEquals(Integer.valueOf(1), offsetRows.get(24));
      assertEquals(Integer.valueOf(0), offsetRows.get(25));
      assertEquals(Integer.valueOf(0), offsetRows.get(26));
      assertEquals(Integer.valueOf(0), offsetRows.get(1000));
      try {
        query(direct, template, 10, -1, false);
        probe("U1-ties offset=-1 -> accepted (unexpected)");
        assertEquals("negative offset must be rejected", "accepted");
      } catch (RuntimeException e) {
        probe("U1-ties offset=-1 -> %s: %s", e.getClass().getSimpleName(), e.getMessage());
      }

      // Page sweep: page sizes 1/2/3/7, three repeats. Page sizes per page must be exact; the
      // id multiset may not be, because ties have no total order.
      for (int pageSize : new int[] {1, 2, 3, 7}) {
        int expectedPages = (total + pageSize - 1) / pageSize;
        List<List<Integer>> runs = new ArrayList<>();
        List<String> pageSizeProblems = new ArrayList<>();
        for (int run = 0; run < 3; run++) {
          List<Integer> concatenated = new ArrayList<>();
          for (int page = 0; page < expectedPages; page++) {
            int offset = page * pageSize;
            List<Integer> ids = queryIds(query(direct, template, pageSize, offset, false));
            int expectedRows = Math.min(pageSize, total - offset);
            if (ids.size() != expectedRows) {
              pageSizeProblems.add("offset=" + offset + " returned " + ids.size());
            }
            concatenated.addAll(ids);
          }
          runs.add(concatenated);
        }
        Map<Integer, Integer> counts = toCountMap(runs.get(0));
        int duplicated = 0;
        int missing = 0;
        for (Map.Entry<Integer, Integer> entry : counts.entrySet()) {
          if (entry.getValue() > 1) {
            duplicated += entry.getValue() - 1;
          }
        }
        missing += total - counts.size();
        probe(
            "U1-ties pageSize=%d pages=%d rows=%d repeatableAcrossRuns=%s duplicatedIds=%d missingIds=%d ids=%s",
            pageSize,
            expectedPages,
            runs.get(0).size(),
            runs.get(0).equals(runs.get(1)) && runs.get(0).equals(runs.get(2)),
            duplicated,
            missing,
            runs.get(0));
        assertEquals(
            Collections.emptyList(),
            pageSizeProblems,
            "pageSize=" + pageSize + ": every page must return min(pageSize, total-offset) rows");
      }
    } finally {
      direct.close();
    }
  }

  /**
   * The paging premise with a strictly decreasing score column: the score defines a total order, so
   * offset continuation has to be exact. This separates "ties are unordered" from "offset is
   * broken".
   */
  @Test
  public void u1QueryTableOffsetPagingDistinctScores() throws Exception {
    probeLines.clear();
    RecordingDirectoryNamespace.reset();

    List<String> bodies = new ArrayList<>();
    for (int tf = 1; tf <= 20; tf++) {
      bodies.add(repeat("alpha", tf) + " beta");
    }
    for (int i = 0; i < 5; i++) {
      bodies.add("gamma delta");
    }
    String table = createFtsTable(NS_CATALOG, "u1_paging_distinct", bodies, false);
    QueryTableRequest template = captureSparkRequest(table);
    int total = 20;

    DirectoryNamespace direct =
        newDirectNamespace(RecordingDirectoryNamespace.lastInitializeProperties());
    try {
      List<Integer> baseline = queryIds(query(direct, template, 1000, null, false));
      List<Float> baselineScores = queryScores(query(direct, template, 1000, null, false));
      probe("U1-distinct rows=%d scores=%s ids=%s", baseline.size(), baselineScores, baseline);
      assertEquals(total, baseline.size(), "fixture must have 20 matches");
      assertEquals(
          total,
          new java.util.HashSet<>(baselineScores).size(),
          "fixture must have distinguishable scores");
      for (int i = 1; i < baselineScores.size(); i++) {
        assertTrue(
            baselineScores.get(i - 1) > baselineScores.get(i),
            "with distinct scores the server order must be strictly decreasing");
      }
      List<Integer> second = queryIds(query(direct, template, 1000, null, false));
      assertEquals(baseline, second, "with distinct scores the full order must be repeatable");

      for (int pageSize : new int[] {1, 2, 3, 7}) {
        int expectedPages = (total + pageSize - 1) / pageSize;
        List<List<Integer>> runs = new ArrayList<>();
        for (int run = 0; run < 3; run++) {
          List<Integer> concatenated = new ArrayList<>();
          for (int page = 0; page < expectedPages; page++) {
            int offset = page * pageSize;
            List<Integer> ids = queryIds(query(direct, template, pageSize, offset, false));
            assertEquals(
                Math.min(pageSize, total - offset),
                ids.size(),
                "page " + page + " of pageSize=" + pageSize + " has the wrong size");
            concatenated.addAll(ids);
          }
          runs.add(concatenated);
        }
        probe("U1-distinct pageSize=%d ids=%s", pageSize, runs.get(0));
        assertEquals(runs.get(0), runs.get(1), "pageSize=" + pageSize + " run 2 differs");
        assertEquals(runs.get(0), runs.get(2), "pageSize=" + pageSize + " run 3 differs");
        assertEquals(
            baseline,
            runs.get(0),
            "pageSize="
                + pageSize
                + " must reproduce the full order exactly when scores are distinct");
      }
    } finally {
      direct.close();
    }
  }

  /**
   * End-to-end paging through Spark SQL: {@code ORDER BY _score DESC LIMIT p OFFSET o}. Spark keeps
   * its own TopN, asks the server for {@code k = p + o} and never pushes {@code offset} (recorded
   * below); the pages are exact only when the score column defines a total order.
   */
  @Test
  public void u1SparkOffsetPaging() {
    probeLines.clear();
    RecordingDirectoryNamespace.reset();

    List<String> tieBodies = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      tieBodies.add("alpha beta");
    }
    for (int i = 0; i < 5; i++) {
      tieBodies.add("alpha alpha alpha beta");
    }
    List<String> distinctBodies = new ArrayList<>();
    for (int tf = 1; tf <= 20; tf++) {
      distinctBodies.add(repeat("alpha", tf) + " beta");
    }
    String tieTable = createFtsTable(NS_CATALOG, "u1_spark_ties", tieBodies, false);
    String distinctTable = createFtsTable(NS_CATALOG, "u1_spark_distinct", distinctBodies, false);
    String singleFragment = createFtsTable(NS_CATALOG, "u1_spark_single", tieBodies, true);
    probe(
        "U1-spark fixture fragments: ties=%d distinct=%d single=%d",
        fragmentCount(tieTable), fragmentCount(distinctTable), fragmentCount(singleFragment));

    pagingSweep("ties", tieTable, false);
    pagingSweep("distinct", distinctTable, true);

    // A single-fragment dataset is the only case where pushOffset can engage. A ranked query never
    // uses it (Spark keeps TopN), an unranked LIMIT/OFFSET does.
    String singleBase =
        "SELECT id, _score FROM " + singleFragment + " WHERE lance_match(body, 'alpha')";
    RecordingDirectoryNamespace.reset();
    int rankedRows =
        spark.sql(singleBase + " ORDER BY _score DESC LIMIT 3 OFFSET 2").collectAsList().size();
    QueryTableRequest rankedRequest = RecordingDirectoryNamespace.requests().get(0);
    probe(
        "U1-spark single-fragment ranked LIMIT+OFFSET rows=%d request k=%s offset=%s",
        rankedRows, rankedRequest.getK(), rankedRequest.getOffset());
    assertEquals(3, rankedRows);
    assertNull(rankedRequest.getOffset(), "rated paging must not push offset (Spark keeps TopN)");

    String multiBase = "SELECT id, _score FROM " + tieTable + " WHERE lance_match(body, 'alpha')";
    for (String query :
        new String[] {singleBase + " LIMIT 3 OFFSET 2", multiBase + " LIMIT 3 OFFSET 2"}) {
      RecordingDirectoryNamespace.reset();
      int rows = spark.sql(query).collectAsList().size();
      QueryTableRequest request = RecordingDirectoryNamespace.requests().get(0);
      probe(
          "U1-spark unranked LIMIT+OFFSET rows=%d request k=%s offset=%s fragments=%d",
          rows,
          request.getK(),
          request.getOffset(),
          query.contains("single") ? 1 : fragmentCount(tieTable));
      assertEquals(3, rows, "LIMIT 3 OFFSET 2 returns 3 rows");
      if (query.contains("single")) {
        assertEquals(
            Integer.valueOf(5), request.getK(), "single-fragment offset pushdown: k=offset+limit");
        assertEquals(Integer.valueOf(2), request.getOffset(), "single-fragment offset is pushed");
      } else {
        assertNull(request.getOffset(), "multi-fragment datasets cannot push the offset");
      }
    }
  }

  /** Concatenates {@code LIMIT p OFFSET o} pages and compares the multiset with the full result. */
  private void pagingSweep(String label, String table, boolean expectExact) {
    String base = "SELECT id, _score FROM " + table + " WHERE lance_match(body, 'alpha')";
    List<Integer> fullIds = sparkIds(spark.sql(base + " ORDER BY _score DESC").collectAsList());
    probe("U1-spark[%s] full ids=%s", label, fullIds);
    List<String> violations = new ArrayList<>();
    for (int pageSize : new int[] {1, 2, 3, 7}) {
      List<Integer> concatenated = new ArrayList<>();
      List<String> requestShapes = new ArrayList<>();
      for (int offset = 0; offset < fullIds.size(); offset += pageSize) {
        RecordingDirectoryNamespace.reset();
        List<Integer> page =
            sparkIds(
                spark
                    .sql(base + " ORDER BY _score DESC LIMIT " + pageSize + " OFFSET " + offset)
                    .collectAsList());
        QueryTableRequest request = RecordingDirectoryNamespace.requests().get(0);
        requestShapes.add("o=" + offset + "->k=" + request.getK() + ",off=" + request.getOffset());
        concatenated.addAll(page);
      }
      int duplicated = 0;
      Map<Integer, Integer> counts = toCountMap(concatenated);
      for (int count : counts.values()) {
        duplicated += count - 1;
      }
      probe(
          "U1-spark[%s] pageSize=%d rows=%d duplicatedIds=%d missingIds=%d ids=%s requests=%s",
          label,
          pageSize,
          concatenated.size(),
          duplicated,
          fullIds.size() - counts.size(),
          concatenated,
          requestShapes);
      if (!toCountMap(fullIds).equals(counts)) {
        violations.add("pageSize=" + pageSize + ": paged rows duplicate or drop rows");
      }
      if (expectExact && !fullIds.equals(concatenated)) {
        violations.add("pageSize=" + pageSize + ": page order differs from the full order");
      }
    }
    if (expectExact) {
      assertEquals(Collections.emptyList(), violations, label + ": paging must be exact");
    } else {
      probe("U1-spark[%s] violations (ties): %d %s", label, violations.size(), violations);
    }
  }

  // ────────────────────────────────────────────────────────────────────────────
  // U2 — single-column lance_match top-k exactness
  // ────────────────────────────────────────────────────────────────────────────

  /** k=1..N against the full match set, for plain match (ties), fuzziness and phrase+slop. */
  @Test
  public void u2TopKExactness() {
    probeLines.clear();
    RecordingDirectoryNamespace.reset();

    List<String> bodies = new ArrayList<>();
    // Scores vary with term frequency; groups of rows share a score, and the largest tie group is
    // deliberately bigger than most of the probed k values.
    for (int tf = 1; tf <= 4; tf++) {
      for (int copy = 0; copy < 3; copy++) {
        bodies.add(repeat("alpha", tf) + " beta filler");
      }
    }
    for (int i = 0; i < 6; i++) {
      bodies.add("alpha beta");
    }
    for (int i = 0; i < 4; i++) {
      bodies.add("gama doc " + i); // typo: only matches with fuzziness=1
    }
    for (int i = 0; i < 3; i++) {
      bodies.add("alpha beta gamma");
    }
    for (int i = 0; i < 3; i++) {
      bodies.add("gamma delta");
    }
    String namespaceTable = createFtsTable(NS_CATALOG, "u2_topk", bodies, false);
    String localTable = createFtsTable(LOCAL_CATALOG, "u2_topk_local", bodies, false);

    List<String> violations = new ArrayList<>();
    List<Object[]> variants = new ArrayList<>();
    variants.add(
        new Object[] {
          "namespace match/ties", namespaceTable, "lance_match(body, 'alpha')", true, 0
        });
    variants.add(
        new Object[] {
          "namespace match/fuzziness=1",
          namespaceTable,
          "lance_match(body, 'gama', 'fuzziness=1')",
          false,
          6
        });
    variants.add(
        new Object[] {
          "namespace phrase/slop=2",
          namespaceTable,
          "lance_match_phrase(body, 'alpha beta', 2)",
          false,
          6
        });
    variants.add(
        new Object[] {
          "namespace match/operator=AND",
          namespaceTable,
          "lance_match(body, 'alpha gamma', 'operator=AND')",
          false,
          3
        });
    variants.add(
        new Object[] {"local match/ties", localTable, "lance_match(body, 'alpha')", true, 0});
    variants.add(
        new Object[] {
          "local phrase/slop=2", localTable, "lance_match_phrase(body, 'alpha beta', 2)", false, 6
        });

    for (Object[] variant : variants) {
      String label = (String) variant[0];
      String table = (String) variant[1];
      String predicate = (String) variant[2];
      boolean fullSweep = (Boolean) variant[3];
      int reducedSize = (Integer) variant[4];
      sweepTopK(label, table, predicate, fullSweep, reducedSize, violations);
    }

    probe("U2 violations: %d %s", violations.size(), violations);
    assertEquals(Collections.emptyList(), violations, "U2 top-k exactness violations");
  }

  /**
   * Compares {@code ORDER BY _score DESC LIMIT k} with the full match set for every probed k.
   *
   * <p>The strong invariant is score-level: the returned scores must be exactly the k highest
   * scores of the full match set. Ids are compared as a set when the prefix contains whole tie
   * groups; a prefix that cuts through a tie group may be satisfied by any subset, so only
   * membership and uniqueness are asserted there. Tie *order* is recorded, not asserted, because
   * the server only promises score ordering.
   */
  private void sweepTopK(
      String label,
      String table,
      String predicate,
      boolean fullSweep,
      int reducedSize,
      List<String> violations) {
    String base = "SELECT id, _score FROM " + table + " WHERE " + predicate;
    List<Row> full = spark.sql(base + " ORDER BY _score DESC").collectAsList();
    List<Integer> fullIds = sparkIds(full);
    List<Float> fullScores = sparkScores(full);
    int n = full.size();
    probe("U2[%s] full matches n=%d scores=%s ids=%s", label, n, fullScores, fullIds);
    if (n == 0) {
      violations.add(label + ": fixture matched no rows");
      return;
    }

    List<Integer> ks = new ArrayList<>();
    if (fullSweep) {
      for (int k = 1; k <= n; k++) {
        ks.add(k);
      }
    } else {
      for (int k : new int[] {1, 2, 3, Math.max(1, reducedSize), Math.max(1, n - 1), n, n + 1}) {
        if (k >= 1 && !ks.contains(k)) {
          ks.add(k);
        }
      }
      Collections.sort(ks);
    }

    int exactOrder = 0;
    int wholeTieGroupSet = 0;
    int cutTieGroup = 0;
    for (int k : ks) {
      RecordingDirectoryNamespace.reset();
      List<Row> top = spark.sql(base + " ORDER BY _score DESC LIMIT " + k).collectAsList();
      List<Integer> ids = sparkIds(top);
      List<Float> scores = sparkScores(top);
      int expectedRows = Math.min(k, n);
      if (ids.size() != expectedRows) {
        violations.add(label + ": LIMIT " + k + " returned " + ids.size() + " rows");
        continue;
      }
      List<Float> expectedScores = fullScores.subList(0, expectedRows);
      if (!expectedScores.equals(scores)) {
        violations.add(
            label + ": LIMIT " + k + " scores " + scores + " != top-k scores " + expectedScores);
        continue;
      }
      if (ids.size() != new java.util.HashSet<>(ids).size()) {
        violations.add(label + ": LIMIT " + k + " returned duplicate ids " + ids);
      }
      if (!fullIds.containsAll(ids)) {
        violations.add(label + ": LIMIT " + k + " returned ids outside the full match set " + ids);
      }

      float boundary = expectedScores.get(expectedRows - 1);
      int boundaryInFull = Collections.frequency(fullScores, boundary);
      int boundaryInPrefix = Collections.frequency(expectedScores, boundary);
      boolean cutsTieGroup = boundaryInPrefix < boundaryInFull;
      if (cutsTieGroup) {
        cutTieGroup++;
      } else {
        wholeTieGroupSet++;
        if (!new java.util.HashSet<>(fullIds.subList(0, expectedRows))
            .equals(new java.util.HashSet<>(ids))) {
          violations.add(
              label
                  + ": LIMIT "
                  + k
                  + " id set "
                  + ids
                  + " != top-k set "
                  + fullIds.subList(0, expectedRows));
        }
      }
      boolean sameOrder = fullIds.subList(0, expectedRows).equals(ids);
      if (sameOrder) {
        exactOrder++;
      }

      QueryTableRequest request =
          RecordingDirectoryNamespace.requests().isEmpty()
              ? null
              : RecordingDirectoryNamespace.requests().get(0);
      if (label.startsWith("namespace")) {
        if (request == null || request.getK() == null) {
          violations.add(label + ": LIMIT " + k + " did not reach queryTable");
        } else if (request.getK() != k) {
          violations.add(label + ": LIMIT " + k + " pushed k=" + request.getK() + " to queryTable");
        }
      } else if (request != null) {
        violations.add(label + ": the local path must not call queryTable");
      }

      // Determinism of the same request: does a repeated identical query return the same order?
      if (sameOrder && k <= 4) {
        RecordingDirectoryNamespace.reset();
        List<Integer> again =
            sparkIds(spark.sql(base + " ORDER BY _score DESC LIMIT " + k).collectAsList());
        if (!again.equals(ids)) {
          probe(
              "U2[%s] k=%d repeated identical query changed order: %s vs %s", label, k, ids, again);
        }
      }
    }
    probe(
        "U2[%s] probed k=%s: score-prefix exact for all; whole-tie-group set checks=%d,"
            + " cut-tie-group ks=%d, order identical to full sort=%d/%d",
        label, ks, wholeTieGroupSet, cutTieGroup, exactOrder, ks.size());
  }

  // ────────────────────────────────────────────────────────────────────────────
  // U3 — Spark plan contract: Sort/Limit retained when top-N cannot be pushed
  // ────────────────────────────────────────────────────────────────────────────

  @Test
  public void u3PlanContract() {
    probeLines.clear();
    RecordingDirectoryNamespace.reset();

    List<String> bodies = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      bodies.add("alpha beta");
    }
    for (int i = 0; i < 5; i++) {
      bodies.add("alpha alpha alpha beta");
    }
    String table = createFtsTable(NS_CATALOG, "u3_plan", bodies, false);
    String where = " WHERE lance_match(body, 'alpha')";
    String base = "SELECT id, _score FROM " + table;

    // (label, sql, expect global ordering, expect limit node, expect residual filter)
    List<Object[]> cases = new ArrayList<>();
    cases.add(new Object[] {"no-limit", base + where, false, false, false});
    cases.add(new Object[] {"limit-only", base + where + " LIMIT 5", false, true, false});
    cases.add(
        new Object[] {
          "order-limit", base + where + " ORDER BY _score DESC LIMIT 5", true, true, false
        });
    cases.add(
        new Object[] {"residual-mod", base + where + " AND MOD(id, 2) = 1", false, false, true});
    cases.add(
        new Object[] {"residual-score", base + where + " AND _score > 0", false, false, true});
    cases.add(
        new Object[] {
          "residual-mod-order-limit",
          base + where + " AND MOD(id, 2) = 1 ORDER BY _score DESC LIMIT 5",
          true,
          true,
          true
        });
    cases.add(
        new Object[] {
          "residual-mod-limit", base + where + " AND MOD(id, 2) = 1 LIMIT 5", false, true, true
        });
    cases.add(
        new Object[] {
          "residual-score-limit", base + where + " AND _score > 0 LIMIT 5", false, true, true
        });
    cases.add(
        new Object[] {
          "residual-score-order-limit",
          base + where + " AND _score > 0 ORDER BY _score DESC LIMIT 5",
          true,
          true,
          true
        });
    cases.add(
        new Object[] {
          "order-limit-offset",
          base + where + " ORDER BY _score DESC LIMIT 2 OFFSET 2",
          true,
          true,
          false
        });

    for (Object[] testCase : cases) {
      String label = (String) testCase[0];
      String sql = (String) testCase[1];
      boolean expectOrdering = (Boolean) testCase[2];
      boolean expectLimit = (Boolean) testCase[3];
      boolean expectResidual = (Boolean) testCase[4];

      RecordingDirectoryNamespace.reset();
      List<Row> rows = spark.sql(sql).collectAsList();
      String plan = spark.sql(sql).queryExecution().executedPlan().toString();
      PlanFlags flags = PlanFlags.of(plan);
      QueryTableRequest request =
          RecordingDirectoryNamespace.requests().isEmpty()
              ? null
              : RecordingDirectoryNamespace.requests().get(0);
      probe(
          "U3[%s] rows=%d sort=%s topN=%s collectLimit=%s globalLimit=%s localLimit=%s offset=%s filter=%s"
              + " | request k=%s offset=%s",
          label,
          rows.size(),
          flags.sort,
          flags.takeOrdered,
          flags.collectLimit,
          flags.globalLimit,
          flags.localLimit,
          flags.offset,
          flags.filter,
          request == null ? null : request.getK(),
          request == null ? null : request.getOffset());
      probe("U3[%s] plan=%s", label, plan.replace('\n', ' ').replaceAll("\\s+", " "));

      if (expectOrdering) {
        assertTrue(
            flags.sort || flags.takeOrdered,
            label + ": Spark must keep a global Sort/TakeOrderedAndProject above the scan");
      }
      if (expectLimit) {
        assertTrue(
            flags.collectLimit || flags.globalLimit || flags.takeOrdered || flags.localLimit,
            label + ": Spark must keep a global limit node above the scan");
      } else {
        assertFalse(
            flags.collectLimit || flags.globalLimit || flags.localLimit,
            label + ": no limit was requested, so no limit node may appear");
      }
      if (expectResidual) {
        assertTrue(flags.filter, label + ": the residual predicate must stay in the Spark plan");
        assertEquals(
            Integer.valueOf(Integer.MAX_VALUE),
            request == null ? null : request.getK(),
            label + ": a residual predicate must force k=Integer.MAX_VALUE (no server-side cut)");
      }
    }
  }

  /**
   * Direct probe of the actual {@code pushLimit}/{@code pushTopN}/{@code pushOffset} return values.
   */
  @Test
  public void u3PushdownReturnValues() {
    probeLines.clear();
    RecordingDirectoryNamespace.reset();

    List<String> bodies = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      bodies.add("alpha beta");
    }
    String multiFragment = createFtsTable(NS_CATALOG, "u3_multi", bodies, false);
    String singleFragment = createFtsTable(NS_CATALOG, "u3_single", bodies, true);
    probe(
        "U3 fixture fragments: multi=%d single=%d",
        fragmentCount(multiFragment), fragmentCount(singleFragment));

    String ftsJson = FullTextQueryUtils.fullTextQueryToString(FullTextQuery.match("alpha", "body"));
    SortOrder scoreDesc =
        new TestSortOrder(LanceConstant.SCORE, SortDirection.DESCENDING, NullOrdering.NULLS_LAST);
    SortOrder idAsc = new TestSortOrder("id", SortDirection.ASCENDING, NullOrdering.NULLS_FIRST);

    LanceScanBuilder limitBuilder = newBuilder(multiFragment, ftsJson);
    boolean limitAccepted = limitBuilder.pushLimit(5);
    LanceSearchInputPartition limitPartition = firstPartition(limitBuilder.build());
    probe(
        "U3 pushLimit(5)=%s -> scan query k=%s offset=%s",
        limitAccepted, limitPartition.getQuery().getK(), limitPartition.getQuery().getOffset());
    assertTrue(limitAccepted, "pushLimit must be accepted when no predicate is residual");

    LanceScanBuilder topNBuilder = newBuilder(multiFragment, ftsJson);
    boolean topNAccepted = topNBuilder.pushTopN(new SortOrder[] {scoreDesc}, 5);
    LanceSearchInputPartition topNPartition = firstPartition(topNBuilder.build());
    probe(
        "U3 pushTopN([_score DESC], 5)=%s -> scan query k=%s",
        topNAccepted, topNPartition.getQuery().getK());
    assertTrue(topNAccepted, "an FTS scan with _score DESC must accept the top-N");

    LanceScanBuilder offsetMultiBuilder = newBuilder(multiFragment, ftsJson);
    boolean offsetMulti = offsetMultiBuilder.pushOffset(2);
    probe("U3 pushOffset(2) on %d-fragment table=%s", fragmentCount(multiFragment), offsetMulti);
    LanceScanBuilder offsetSingleBuilder = newBuilder(singleFragment, ftsJson);
    boolean offsetSingle = offsetSingleBuilder.pushOffset(2);
    probe("U3 pushOffset(2) on %d-fragment table=%s", fragmentCount(singleFragment), offsetSingle);
    assertFalse(offsetMulti, "offset pushdown is gated on a single-fragment dataset");
    assertTrue(offsetSingle, "single-fragment datasets must accept the offset pushdown");

    // Residual predicate that Spark can translate but Lance declines (metadata column): the builder
    // must then refuse limit/top-N/offset.
    LanceScanBuilder residualBuilder = newBuilder(multiFragment, ftsJson);
    Predicate[] residual =
        residualBuilder.pushPredicates(
            new Predicate[] {TestPredicates.gt(LanceConstant.SCORE, 0.0f)});
    probe("U3 pushPredicates([_score > 0]) leaves %d residual", residual.length);
    boolean residualLimit = residualBuilder.pushLimit(5);
    boolean residualTopN = residualBuilder.pushTopN(new SortOrder[] {scoreDesc}, 5);
    boolean residualOffset = residualBuilder.pushOffset(2);
    LanceSearchInputPartition residualPartition = firstPartition(residualBuilder.build());
    probe(
        "U3 with residual: pushLimit(5)=%s pushTopN=%s pushOffset(2)=%s -> scan k=%s offset=%s",
        residualLimit,
        residualTopN,
        residualOffset,
        residualPartition.getQuery().getK(),
        residualPartition.getQuery().getOffset());
    assertFalse(residualLimit, "pushLimit must be refused when a residual predicate remains");
    assertFalse(residualTopN, "pushTopN must be refused when a residual predicate remains");
    assertFalse(residualOffset, "pushOffset must be refused when a residual predicate remains");
    assertEquals(
        Integer.valueOf(Integer.MAX_VALUE),
        residualPartition.getQuery().getK(),
        "a residual predicate must force k=Integer.MAX_VALUE");
    assertNull(
        residualPartition.getQuery().getOffset(), "a residual predicate must not push an offset");

    // Pushable scalar filter (no residual): all three pushdowns stay available.
    LanceScanBuilder scalarBuilder = newBuilder(multiFragment, ftsJson);
    Predicate[] scalarResidual =
        scalarBuilder.pushPredicates(new Predicate[] {TestPredicates.gt("id", 0)});
    boolean scalarLimit = scalarBuilder.pushLimit(5);
    probe(
        "U3 pushPredicates([id > 0]) leaves %d residual; pushLimit(5)=%s",
        scalarResidual.length, scalarLimit);
    assertEquals(0, scalarResidual.length, "id > 0 must be pushed natively");
    assertTrue(scalarLimit, "a fully pushed filter must not block pushLimit");

    // Only _score DESC is a valid top-N ordering for FTS.
    LanceScanBuilder idOrderBuilder = newBuilder(multiFragment, ftsJson);
    boolean idTopN = idOrderBuilder.pushTopN(new SortOrder[] {idAsc}, 5);
    probe("U3 pushTopN([id ASC], 5) with FTS=%s", idTopN);
    assertFalse(idTopN, "FTS top-N only accepts a single _score DESC ordering");

    LanceScanBuilder scoreAscBuilder = newBuilder(multiFragment, ftsJson);
    boolean scoreAsc =
        scoreAscBuilder.pushTopN(
            new SortOrder[] {
              new TestSortOrder(
                  LanceConstant.SCORE, SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
            },
            5);
    probe("U3 pushTopN([_score ASC], 5) with FTS=%s", scoreAsc);
    assertFalse(scoreAsc, "FTS top-N only accepts _score DESC");

    // Sanity check the proxy used above: a real Spark top-N query must leave k=5 in the request.
    RecordingDirectoryNamespace.reset();
    spark
        .sql("SELECT id, _score FROM " + multiFragment + where() + " ORDER BY _score DESC LIMIT 5")
        .collectAsList();
    QueryTableRequest observed = RecordingDirectoryNamespace.requests().get(0);
    probe(
        "U3 observed Spark queryTable request: k=%s offset=%s",
        observed.getK(), observed.getOffset());
    assertEquals(Integer.valueOf(5), observed.getK(), "Spark's real top-N query must push k=5");
  }

  // ────────────────────────────────────────────────────────────────────────────
  // helpers
  // ────────────────────────────────────────────────────────────────────────────

  private static String where() {
    return " WHERE lance_match(body, 'alpha')";
  }

  /** Runs one Spark FTS query and returns the exact request the connector sent to queryTable. */
  private QueryTableRequest captureSparkRequest(String table) {
    RecordingDirectoryNamespace.reset();
    spark
        .sql("SELECT id, _score FROM " + table + " WHERE lance_match(body, 'alpha')")
        .collectAsList();
    return RecordingDirectoryNamespace.requests().get(0);
  }

  private static DirectoryNamespace newDirectNamespace(Map<String, String> props) {
    RecordingDirectoryNamespace namespace = new RecordingDirectoryNamespace();
    namespace.initialize(props, LanceRuntime.allocator());
    return namespace;
  }

  private String createFtsTable(
      String catalog, String name, List<String> bodies, boolean singleFragment) {
    String full = catalog + ".default." + name;
    spark.sql("CREATE TABLE " + full + " (id INT, body STRING) USING lance");
    if (singleFragment) {
      List<Row> rows = new ArrayList<>();
      for (int i = 0; i < bodies.size(); i++) {
        rows.add(RowFactory.create(i, bodies.get(i)));
      }
      StructType schema =
          new StructType()
              .add("id", DataTypes.IntegerType, false)
              .add("body", DataTypes.StringType, true);
      try {
        spark.createDataFrame(rows, schema).repartition(1).writeTo(full).append();
      } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
        throw new IllegalStateException("cannot append to " + full, e);
      }
    } else {
      // Two INSERTs, each written by up to `local[4]` tasks, so the table has multiple fragments.
      int half = Math.max(1, (bodies.size() + 1) / 2);
      for (int start = 0; start < bodies.size(); start += half) {
        int end = Math.min(bodies.size(), start + half);
        StringBuilder values = new StringBuilder();
        for (int i = start; i < end; i++) {
          if (values.length() > 0) {
            values.append(", ");
          }
          values
              .append('(')
              .append(i)
              .append(", '")
              .append(bodies.get(i).replace("'", "''"))
              .append("')");
        }
        spark.sql("INSERT INTO " + full + " VALUES " + values);
      }
    }
    spark.sql(
        "ALTER TABLE "
            + full
            + " CREATE INDEX fts_body USING fts (body) WITH ("
            + FTS_INDEX_OPTIONS
            + ")");
    return full;
  }

  private int fragmentCount(String fullTable) {
    LanceDataset table = (LanceDataset) loadTable(fullTable);
    try (org.lance.Dataset dataset = Utils.openDatasetBuilder(table.readOptions()).build()) {
      return dataset.getFragments().size();
    }
  }

  private LanceScanBuilder newBuilder(String fullTable, String ftsJson) {
    Table table = loadTable(fullTable);
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            Collections.singletonMap(LanceSparkReadOptions.CONFIG_FULL_TEXT_QUERY, ftsJson));
    return (LanceScanBuilder) ((SupportsRead) table).newScanBuilder(options);
  }

  private Table loadTable(String fullTable) {
    String[] parts = fullTable.split("\\.");
    String catalogName = parts[0];
    CatalogPlugin plugin = spark.sessionState().catalogManager().catalog(catalogName);
    String[] namespace = Arrays.copyOfRange(parts, 1, parts.length - 1);
    try {
      return ((TableCatalog) plugin).loadTable(Identifier.of(namespace, parts[parts.length - 1]));
    } catch (Exception e) {
      throw new IllegalStateException("cannot load " + fullTable, e);
    }
  }

  private static LanceSearchInputPartition firstPartition(Scan scan) {
    return (LanceSearchInputPartition) ((Batch) scan).planInputPartitions()[0];
  }

  /** Minimal SortOrder: Spark 3.5 exposes SortOrder as an interface, not a record. */
  private static final class TestSortOrder implements SortOrder {
    private final String columnName;
    private final SortDirection direction;
    private final NullOrdering nullOrdering;

    TestSortOrder(String columnName, SortDirection direction, NullOrdering nullOrdering) {
      this.columnName = columnName;
      this.direction = direction;
      this.nullOrdering = nullOrdering;
    }

    @Override
    public Expression expression() {
      return FieldReference.apply(columnName);
    }

    @Override
    public SortDirection direction() {
      return direction;
    }

    @Override
    public NullOrdering nullOrdering() {
      return nullOrdering;
    }
  }

  private List<Map<String, Object>> query(
      DirectoryNamespace namespace,
      QueryTableRequest template,
      Integer k,
      Integer offset,
      boolean withRowId) {
    QueryTableRequest request = new QueryTableRequest();
    request.setId(new ArrayList<>(template.getId()));
    request.setColumns(template.getColumns());
    request.setFullTextQuery(template.getFullTextQuery());
    // queryTable requires a non-null vector object even for a full-text request.
    request.setVector(template.getVector());
    request.setK(k);
    if (offset != null) {
      request.setOffset(offset);
    }
    request.setPrefilter(Boolean.TRUE);
    request.setWithRowId(withRowId);
    QueryTableResponse response = namespace.queryTable(request);
    try {
      return decodeArrow(response.getData());
    } catch (IOException e) {
      throw new IllegalStateException("cannot decode queryTable response", e);
    }
  }

  private static List<Map<String, Object>> decodeArrow(byte[] data) throws IOException {
    List<Map<String, Object>> rows = new ArrayList<>();
    BufferAllocator allocator = LanceRuntime.allocator();
    try (ArrowFileReader reader =
        new ArrowFileReader(new ByteArrayReadableSeekableByteChannel(data), allocator)) {
      VectorSchemaRoot root = reader.getVectorSchemaRoot();
      while (reader.loadNextBatch()) {
        for (int row = 0; row < root.getRowCount(); row++) {
          Map<String, Object> values = new LinkedHashMap<>();
          for (FieldVector vector : root.getFieldVectors()) {
            values.put(vector.getField().getName(), vector.getObject(row));
          }
          rows.add(values);
        }
      }
    }
    return rows;
  }

  private static List<Integer> queryIds(List<Map<String, Object>> rows) {
    List<Integer> ids = new ArrayList<>();
    for (Map<String, Object> row : rows) {
      ids.add(((Number) row.get("id")).intValue());
    }
    return ids;
  }

  private static List<Float> queryScores(List<Map<String, Object>> rows) {
    List<Float> scores = new ArrayList<>();
    for (Map<String, Object> row : rows) {
      scores.add(((Number) row.get("_score")).floatValue());
    }
    return scores;
  }

  private static List<Integer> sparkIds(List<Row> rows) {
    List<Integer> ids = new ArrayList<>();
    for (Row row : rows) {
      ids.add(row.getInt(0));
    }
    return ids;
  }

  private static List<Float> sparkScores(List<Row> rows) {
    List<Float> scores = new ArrayList<>();
    for (Row row : rows) {
      scores.add(row.getFloat(1));
    }
    return scores;
  }

  private static Map<Integer, Integer> toCountMap(List<Integer> ids) {
    Map<Integer, Integer> counts = new HashMap<>();
    for (int id : ids) {
      counts.merge(id, 1, Integer::sum);
    }
    return counts;
  }

  private static List<Integer> head(List<Integer> ids, int limit) {
    return ids.subList(0, Math.min(limit, ids.size()));
  }

  private static List<Integer> firstInts(List<Row> rows, int limit) {
    List<Integer> ids = new ArrayList<>();
    for (int i = 0; i < Math.min(limit, rows.size()); i++) {
      ids.add(rows.get(i).getInt(0));
    }
    return ids;
  }

  private static List<Float> distinctScores(List<Row> rows) {
    TreeMap<Float, Integer> counts = new TreeMap<>(Collections.reverseOrder());
    for (Row row : rows) {
      counts.merge(row.getFloat(1), 1, Integer::sum);
    }
    return new ArrayList<>(counts.keySet());
  }

  private static String repeat(String token, int times) {
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < times; i++) {
      if (i > 0) {
        builder.append(' ');
      }
      builder.append(token);
    }
    return builder.toString();
  }

  private void probe(String format, Object... args) {
    String line = String.format(Locale.ROOT, format, args);
    probeLines.add(line);
    System.out.println("PROBE| " + line);
  }

  /** Structural flags read off a Spark physical plan. */
  private static final class PlanFlags {
    final boolean sort;
    final boolean takeOrdered;
    final boolean collectLimit;
    final boolean globalLimit;
    final boolean localLimit;
    final boolean offset;
    final boolean filter;

    private PlanFlags(String plan) {
      this.sort = plan.contains("Sort [");
      this.takeOrdered = plan.contains("TakeOrderedAndProject");
      this.collectLimit = plan.contains("CollectLimit");
      this.globalLimit = plan.contains("GlobalLimit");
      this.localLimit = plan.contains("LocalLimit");
      this.offset = plan.contains("Offset ");
      this.filter = plan.contains("Filter ");
    }

    static PlanFlags of(String plan) {
      return new PlanFlags(plan);
    }
  }

  /**
   * Records every queryTable request/response so the probe can reuse the exact Spark-built query.
   */
  public static class RecordingDirectoryNamespace extends DirectoryNamespace {
    private static final List<QueryTableRequest> REQUESTS = new CopyOnWriteArrayList<>();
    private static final AtomicInteger CONNECTIONS = new AtomicInteger();
    private static volatile Map<String, String> initializeProperties;

    static void reset() {
      REQUESTS.clear();
    }

    static List<QueryTableRequest> requests() {
      return REQUESTS;
    }

    static Map<String, String> lastInitializeProperties() {
      return initializeProperties;
    }

    @Override
    public void initialize(Map<String, String> configProperties, BufferAllocator allocator) {
      initializeProperties = new HashMap<>(configProperties);
      CONNECTIONS.incrementAndGet();
      super.initialize(configProperties, allocator);
    }

    @Override
    public QueryTableResponse queryTable(QueryTableRequest request) {
      REQUESTS.add(request);
      return super.queryTable(request);
    }
  }
}
