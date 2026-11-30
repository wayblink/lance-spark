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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The vocabulary sidecar decides when an export is needed, caches that decision per dataset
 * version, and degrades to the native statistics path on every failure. None of those decisions may
 * make a query fail.
 */
class FtsVocabularySidecarTest {
  private static final String COLUMN = "body";
  private static final String QUERY = "alpha beta";
  private static final long VERSION = 7L;
  private static final String SUMMARY =
      "{\"column\":\"body\",\"output_path\":\"ignored\",\"segments\":1,"
          + "\"total_fragments\":1,\"covered_fragments\":1,\"num_docs\":6,\"total_tokens\":9,"
          + "\"terms\":5,\"blocks\":1,\"bytes\":4096,\"fingerprint\":\"abc123\"}";
  private static final String STATISTICS =
      "{\"total_tokens\":9,\"num_docs\":6,\"token_docs\":{\"alpha\":5,\"beta\":3}}";
  private static final String BUILT_TABLE =
      "file:///tmp/table.lance/_indices/segment-1/corpus_stats.tdf";

  @TempDir Path tempDir;

  private URI datasetRoot;
  private InMemoryFileStore files;
  private FtsVocabularySidecar sidecar;

  @BeforeEach
  void setUp() {
    FtsVocabularySidecar.resetForTest();
    datasetRoot = tempDir.resolve("table.lance").toUri();
    files = new InMemoryFileStore();
    sidecar = new FtsVocabularySidecar(files);
  }

  @Test
  void theTableLivesOutsideTheDirectoriesLanceManages() {
    URI entry = FtsVocabularySidecar.entryUri(datasetRoot, VERSION, COLUMN);
    String path = entry.getPath();

    assertTrue(path.startsWith(datasetRoot.getPath()), path);
    assertTrue(path.contains("/_lance_spark/fts_vocabulary/"), path);
    assertFalse(
        path.contains("/_indices/"), "cleanup_old_versions may delete unreferenced indices");
    assertTrue(path.endsWith("/" + COLUMN + "/v" + VERSION + ".tdf"), path);
    assertTrue(
        FtsVocabularySidecar.entryUri(datasetRoot, VERSION + 1, COLUMN)
            .getPath()
            .endsWith("/v" + (VERSION + 1) + ".tdf"),
        "the version is part of the file name");
    assertFalse(
        FtsVocabularySidecar.entryUri(datasetRoot, VERSION, "title")
            .getPath()
            .contains("/" + COLUMN + "/"),
        "the column is part of the directory name");
  }

  @Test
  void aColumnNameThatIsNotAPathSegmentIsEscaped() {
    String path = FtsVocabularySidecar.entryUri(datasetRoot, VERSION, "a/b c").getPath();

    assertFalse(path.contains("/a/b c/"), path);
    assertTrue(path.contains("/_lance_spark/fts_vocabulary/"), path);
  }

  @Test
  void anExistingExportIsNotRewritten() {
    files.existing.add(FtsVocabularySidecar.entryUri(datasetRoot, VERSION, COLUMN));
    int[] exports = {0};

    Optional<FtsVocabularySidecar.Export> export =
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, path -> exports[0]++ + "");

    assertTrue(export.isPresent(), "an existing export is usable");
    assertEquals(0, exports[0], "no export is needed when the file is already there");
    assertEquals(0, FtsVocabularySidecar.stats().exports);
    assertEquals(1, files.existsCalls);
  }

  @Test
  void theExportRunsOncePerDatasetVersionAndColumn() {
    int[] exports = {0};
    FtsVocabularySidecar.Exporter exporter =
        path -> {
          exports[0]++;
          return SUMMARY;
        };

    Optional<FtsVocabularySidecar.Export> first =
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, exporter);
    Optional<FtsVocabularySidecar.Export> second =
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, exporter);

    assertTrue(first.isPresent());
    assertTrue(second.isPresent());
    assertEquals(1, exports[0], "the process cache must not export again");
    assertEquals(1, files.existsCalls, "a cache hit must not stat the file system again");
    assertEquals("abc123", first.get().fingerprint);
    assertEquals(6, first.get().numDocs);
    assertEquals(9, first.get().totalTokens);
    assertEquals(4096, first.get().bytes);
    assertEquals(1, FtsVocabularySidecar.stats().exports);

    sidecar.ensureExport(datasetRoot, VERSION + 1, COLUMN, null, exporter);
    assertEquals(2, exports[0], "a new dataset version needs its own export");

    sidecar.ensureExport(datasetRoot, VERSION + 1, "title", null, exporter);
    assertEquals(3, exports[0], "a new column needs its own export");
  }

  @Test
  void aFailedExportIsCachedAsUnusable() {
    FtsVocabularySidecar.Exporter failing =
        path -> {
          throw new IllegalStateException("read-only table");
        };

    assertFalse(sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, failing).isPresent());
    assertFalse(sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, failing).isPresent());

    FtsVocabularySidecar.Stats stats = FtsVocabularySidecar.stats();
    assertEquals(1, stats.exportFailures, "the failure is reported once, not retried per query");
    assertEquals(0, stats.exports);
  }

  @Test
  void aSummaryWithoutTheCorpusTotalsIsUnusable() {
    files.existing.clear();
    String noTotals =
        "{\"column\":\"body\",\"segments\":1,\"bytes\":4096,\"fingerprint\":\"abc123\"}";

    assertFalse(
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, path -> noTotals).isPresent());
    assertTrue(
        files.deleted.contains(FtsVocabularySidecar.entryUri(datasetRoot, VERSION, COLUMN)),
        "an export that cannot be trusted is removed so a later version can retry");
    assertEquals(1, FtsVocabularySidecar.stats().exportFailures);
  }

  @Test
  void aSummaryForAnotherColumnOrWithoutBytesIsUnusable() {
    String otherColumn = SUMMARY.replace("\"column\":\"body\"", "\"column\":\"title\"");
    String noBytes = SUMMARY.replace("\"bytes\":4096", "\"bytes\":0");

    assertFalse(
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, null, path -> otherColumn).isPresent());
    // A new version is a new decision, so the second bad summary is exported and rejected again
    // instead of being hidden by the cached failure of the first.
    assertFalse(
        sidecar.ensureExport(datasetRoot, VERSION + 1, COLUMN, null, path -> noBytes).isPresent());
    assertEquals(2, FtsVocabularySidecar.stats().exportFailures);
  }

  @Test
  void aLookupHitReturnsTheScorerPayload() {
    String[] lookedUpPath = {null};
    Optional<byte[]> statistics =
        sidecar.statistics(
            datasetRoot,
            VERSION,
            COLUMN,
            QUERY,
            null,
            path -> SUMMARY,
            (column, queryText, path) -> {
              assertEquals(COLUMN, column);
              assertEquals(QUERY, queryText);
              lookedUpPath[0] = path;
              return STATISTICS;
            });

    assertTrue(statistics.isPresent());
    assertArrayEquals(STATISTICS.getBytes(StandardCharsets.UTF_8), statistics.get());
    assertTrue(lookedUpPath[0].endsWith("/" + COLUMN + "/v" + VERSION + ".tdf"), lookedUpPath[0]);
    FtsVocabularySidecar.Stats stats = FtsVocabularySidecar.stats();
    assertEquals(1, stats.hits);
    assertEquals(0, stats.fallbacks);
  }

  @Test
  void aFailedLookupFallsBackAndForgetsTheBrokenExport() {
    int[] exports = {0};
    int[] lookups = {0};
    FtsVocabularySidecar.Exporter exporter =
        path -> {
          exports[0]++;
          return SUMMARY;
        };

    Optional<byte[]> first =
        sidecar.statistics(
            datasetRoot,
            VERSION,
            COLUMN,
            QUERY,
            null,
            exporter,
            (column, queryText, path) -> {
              lookups[0]++;
              throw new IllegalStateException("file is not a corpus statistics table");
            });
    assertFalse(first.isPresent(), "a failed lookup degrades to the native path");

    assertEquals(1, FtsVocabularySidecar.stats().fallbacks);
    assertEquals(
        FtsVocabularySidecar.entryUri(datasetRoot, VERSION, COLUMN),
        files.deleted.get(0),
        "the damaged export is removed so it can be rebuilt");

    // The cache was invalidated, so the next plan exports again instead of using the same file.
    sidecar.statistics(
        datasetRoot,
        VERSION,
        COLUMN,
        QUERY,
        null,
        exporter,
        (column, queryText, path) -> {
          lookups[0]++;
          return STATISTICS;
        });
    assertEquals(2, lookups[0]);
    assertEquals(2, exports[0], "a failed lookup forces a fresh export");
  }

  @Test
  void anUnreadableFileSystemDegradesInsteadOfFailing() {
    FtsVocabularySidecar failing = new FtsVocabularySidecar(new FailingFileStore());

    Optional<byte[]> statistics =
        failing.statistics(
            datasetRoot,
            VERSION,
            COLUMN,
            QUERY,
            null,
            path -> {
              throw new IOException("read denied");
            },
            (column, queryText, path) -> STATISTICS);

    assertFalse(statistics.isPresent());
    assertEquals(1, FtsVocabularySidecar.stats().exportFailures);
  }

  @Test
  void aBuildTimeTableIsAdoptedWithoutAnExportOrAStat() {
    String[] lookedUpPath = {null};
    Optional<byte[]> statistics =
        sidecar.statistics(
            datasetRoot,
            VERSION,
            COLUMN,
            QUERY,
            column -> BUILT_TABLE,
            path -> {
              throw new AssertionError("a build-time table needs no export");
            },
            (column, queryText, path) -> {
              lookedUpPath[0] = path;
              return STATISTICS;
            });

    assertTrue(statistics.isPresent());
    assertEquals(BUILT_TABLE, lookedUpPath[0]);
    assertEquals(0, files.existsCalls, "an adopted build-time table is never stat-ed");
    FtsVocabularySidecar.Stats stats = FtsVocabularySidecar.stats();
    assertEquals(1, stats.builtHits);
    assertEquals(1, stats.hits);
    assertEquals(0, stats.exports);
    assertEquals(0, stats.exportAttempts);
  }

  @Test
  void aMissingBuildTimeTableIsExportedOnce() {
    int[] exports = {0};
    FtsVocabularySidecar.Exporter exporter =
        path -> {
          exports[0]++;
          return SUMMARY;
        };

    Optional<FtsVocabularySidecar.Export> first =
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, column -> null, exporter);
    Optional<FtsVocabularySidecar.Export> second =
        sidecar.ensureExport(datasetRoot, VERSION, COLUMN, column -> null, exporter);

    assertTrue(first.isPresent());
    assertTrue(second.isPresent());
    assertEquals(1, exports[0], "with no build-time table the export still runs once");
    FtsVocabularySidecar.Stats stats = FtsVocabularySidecar.stats();
    assertEquals(0, stats.builtHits);
    assertEquals(1, stats.builtMisses, "the missing table is a per-version decision");
    assertEquals(1, stats.exports);
  }

  @Test
  void aFailingBuildTimeTableLookupDegradesToAnExport() {
    int[] exports = {0};
    Optional<FtsVocabularySidecar.Export> export =
        sidecar.ensureExport(
            datasetRoot,
            VERSION,
            COLUMN,
            column -> {
              throw new IllegalStateException("no inverted index on the column");
            },
            path -> {
              exports[0]++;
              return SUMMARY;
            });

    assertTrue(export.isPresent(), "the connector's own export still answers");
    assertEquals(1, exports[0]);
    assertEquals(1, FtsVocabularySidecar.stats().builtMisses);
    assertEquals(0, FtsVocabularySidecar.stats().builtHits);
  }

  @Test
  void aBrokenBuildTimeTableIsNotRemovedAndIsSkippedAfterwards() {
    int[] exports = {0};
    FtsVocabularySidecar.Exporter exporter =
        path -> {
          exports[0]++;
          return SUMMARY;
        };

    Optional<byte[]> first =
        sidecar.statistics(
            datasetRoot,
            VERSION,
            COLUMN,
            QUERY,
            column -> BUILT_TABLE,
            exporter,
            (column, queryText, path) -> {
              throw new IllegalStateException("not a corpus statistics table");
            });
    assertFalse(first.isPresent(), "a failed lookup degrades to the native path");
    assertEquals(1, FtsVocabularySidecar.stats().fallbacks);
    assertTrue(files.deleted.isEmpty(), "the index's own table must never be removed");

    int[] builtCalls = {0};
    Optional<byte[]> second =
        sidecar.statistics(
            datasetRoot,
            VERSION,
            COLUMN,
            "gamma",
            column -> {
              builtCalls[0]++;
              return BUILT_TABLE;
            },
            exporter,
            (column, queryText, path) -> {
              assertTrue(path.endsWith("/v" + VERSION + ".tdf"), path);
              return STATISTICS;
            });

    assertTrue(second.isPresent(), "the connector's export answers the next query");
    assertEquals(1, exports[0], "the next plan exports the connector's own table");
    assertEquals(0, builtCalls[0], "a table that could not answer is not consulted again");
  }

  @Test
  void theBuildTimeTableIsResolvedOncePerDatasetVersion() {
    int[] builtCalls = {0};
    FtsVocabularySidecar.BuiltTable built =
        column -> {
          builtCalls[0]++;
          return BUILT_TABLE;
        };
    FtsVocabularySidecar.Exporter unused =
        path -> {
          throw new AssertionError("a build-time table needs no export");
        };

    sidecar.ensureExport(datasetRoot, VERSION, COLUMN, built, unused);
    sidecar.ensureExport(datasetRoot, VERSION, COLUMN, built, unused);

    assertEquals(1, builtCalls[0], "a cached dataset version does not ask the index again");
    assertEquals(1, FtsVocabularySidecar.stats().builtHits);
    assertEquals(0, files.existsCalls, "no stat for a table that is already in the index");

    sidecar.ensureExport(datasetRoot, VERSION + 1, COLUMN, built, unused);
    assertEquals(2, builtCalls[0], "a new dataset version needs its own decision");
  }

  /** Counts the file-system calls the sidecar makes, so the cache can be observed. */
  private static final class InMemoryFileStore implements FtsVocabularySidecar.FileStore {
    final Set<URI> existing = new HashSet<>();
    final List<URI> deleted = new ArrayList<>();
    int existsCalls;

    @Override
    public boolean exists(URI file) {
      existsCalls++;
      return existing.contains(file);
    }

    @Override
    public void delete(URI file) {
      deleted.add(file);
      existing.remove(file);
    }
  }

  private static final class FailingFileStore implements FtsVocabularySidecar.FileStore {
    @Override
    public boolean exists(URI file) throws IOException {
      throw new IOException("no file system for the scheme");
    }

    @Override
    public void delete(URI file) throws IOException {
      throw new IOException("no file system for the scheme");
    }
  }
}
