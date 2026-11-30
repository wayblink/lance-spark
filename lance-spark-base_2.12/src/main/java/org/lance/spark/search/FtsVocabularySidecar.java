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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Version-scoped export of the FTS corpus vocabulary: a sorted {@code (term, document frequency)}
 * table the native library can binary-search per query token.
 *
 * <p>Layout: {@code <dataset-root>/_lance_spark/fts_vocabulary/<column>/v<version>.tdf}. Like the
 * per-query statistics sidecar it lives outside {@code _indices/}, because {@code
 * cleanup_old_versions} treats the directories there as index files and removes the ones no
 * retained manifest references. One file covers every query at that dataset version, so a new query
 * only tokenizes and looks its tokens up instead of re-reading every index segment.
 *
 * <p>The export is written by {@code Dataset.writeFtsCorpusStats}, which returns a JSON summary
 * with the corpus {@code num_docs}/{@code total_tokens} totals, the file {@code bytes} and a {@code
 * fingerprint}. That summary is validated and cached per {@code (dataset root, version, column)},
 * together with the decision that the export is present or unavailable, so planning does not stat
 * the file system or export again once it has decided. A missing file is exported once; every
 * failure (read-only table, missing credentials, no Hadoop file system for the scheme, a summary
 * without the corpus totals) is cached as unavailable and degrades to the per-query statistics path
 * for the rest of the process. A failed vocabulary lookup forgets the cached decision and removes
 * the damaged file, so the next plan rebuilds it instead of falling back forever.
 *
 * <p>Correctness never depends on this cache: it only decides which of two native code paths
 * computes the same statistics payload.
 */
final class FtsVocabularySidecar {
  static final String RELATIVE_DIRECTORY = "_lance_spark/fts_vocabulary";
  static final String FILE_EXTENSION = ".tdf";
  static final long MAX_SUMMARY_BYTES = 1024L * 1024L;
  static final long MAX_STATISTICS_BYTES = 1024L * 1024L;

  private static final int CACHE_ENTRIES = 32;
  private static final Logger LOG = LoggerFactory.getLogger(FtsVocabularySidecar.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Counters COUNTERS = new Counters();

  private static volatile boolean exportFailureReported;
  private static volatile boolean lookupFailureReported;

  private final FileStore store;
  private final Map<Key, Optional<Export>> cache;

  FtsVocabularySidecar(FileStore store) {
    this.store = store;
    this.cache =
        new LinkedHashMap<Key, Optional<Export>>(16, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<Key, Optional<Export>> eldest) {
            return size() > CACHE_ENTRIES;
          }
        };
  }

  /**
   * Makes sure the vocabulary export exists for this dataset version and column, and reports where
   * it is. Never throws: an unavailable export is {@link Optional#empty()}.
   */
  synchronized Optional<Export> ensureExport(
      URI datasetRoot, long version, String column, Exporter exporter) {
    Key key = new Key(datasetRoot, version, column);
    if (cache.containsKey(key)) {
      return cache.get(key);
    }
    Optional<Export> export = export(datasetRoot, version, column, exporter);
    cache.put(key, export);
    return export;
  }

  /**
   * The corpus statistics for one query, read from the exported vocabulary.
   *
   * <p>Falls back to {@link Optional#empty()} when the export is unavailable, the native lookup
   * rejects the file, or the payload is unusable. The caller then computes the statistics with
   * {@code Dataset.ftsCorpusStatistics}. A failed lookup also invalidates the export decision and
   * removes the file, turning a corrupt or stale export into a rebuild on the next plan.
   */
  Optional<byte[]> statistics(
      URI datasetRoot,
      long version,
      String column,
      String queryText,
      Exporter exporter,
      Lookup lookup) {
    Optional<Export> export = ensureExport(datasetRoot, version, column, exporter);
    if (!export.isPresent()) {
      COUNTERS.misses.incrementAndGet();
      return Optional.empty();
    }

    String payload;
    try {
      payload = lookup.lookup(column, queryText, export.get().path.toString());
    } catch (IOException | RuntimeException e) {
      return fallback(datasetRoot, version, column, export.get(), e);
    }
    if (payload == null || payload.isEmpty()) {
      return fallback(
          datasetRoot,
          version,
          column,
          export.get(),
          new IllegalStateException("the vocabulary lookup returned no statistics"));
    }
    byte[] statistics = payload.getBytes(StandardCharsets.UTF_8);
    if (statistics.length > MAX_STATISTICS_BYTES) {
      return fallback(
          datasetRoot,
          version,
          column,
          export.get(),
          new IllegalStateException("the vocabulary statistics payload is too large"));
    }

    COUNTERS.hits.incrementAndGet();
    return Optional.of(statistics);
  }

  private Optional<byte[]> fallback(
      URI datasetRoot, long version, String column, Export export, Exception cause) {
    COUNTERS.fallbacks.incrementAndGet();
    reportLookupFailure(export.path, cause);
    synchronized (this) {
      cache.remove(new Key(datasetRoot, version, column));
    }
    deleteQuietly(export.path);
    return Optional.empty();
  }

  private Optional<Export> export(URI datasetRoot, long version, String column, Exporter exporter) {
    URI target = entryUri(datasetRoot, version, column);
    if (existsQuietly(target)) {
      // Another driver exported it, or this one did before a restart: the native lookup reads the
      // totals from the file footer, so the summary is not needed to use it.
      return Optional.of(Export.existing(target));
    }

    COUNTERS.exportAttempts.incrementAndGet();
    String summary;
    try {
      summary = exporter.export(target.toString());
    } catch (IOException | RuntimeException e) {
      COUNTERS.exportFailures.incrementAndGet();
      reportExportFailure(target, e);
      return Optional.empty();
    }

    Optional<Export> parsed = parseSummary(column, target, summary);
    if (!parsed.isPresent()) {
      COUNTERS.exportFailures.incrementAndGet();
      reportExportFailure(
          target, new IllegalStateException("the export summary has no usable corpus totals"));
      // The summary describes the file we just wrote; if it cannot be trusted the file may be
      // partial, so remove it instead of letting every later plan fail its lookup.
      deleteQuietly(target);
      return Optional.empty();
    }
    COUNTERS.exports.incrementAndGet();
    return parsed;
  }

  private boolean existsQuietly(URI target) {
    try {
      return store.exists(target);
    } catch (IOException | RuntimeException e) {
      LOG.debug("Cannot check the FTS vocabulary export {}: {}", target, e.toString());
      return false;
    }
  }

  private void deleteQuietly(URI target) {
    try {
      store.delete(target);
    } catch (IOException | RuntimeException e) {
      LOG.debug("Cannot remove the unusable FTS vocabulary export {}: {}", target, e.toString());
    }
  }

  /** Warns once per JVM; a read-only table would otherwise log on every new query. */
  private static void reportExportFailure(URI target, Exception cause) {
    if (!exportFailureReported) {
      exportFailureReported = true;
      LOG.warn(
          "Could not export the FTS vocabulary to {}; queries keep using the per-query statistics"
              + " path ({})",
          target,
          cause.toString());
    } else {
      LOG.debug("FTS vocabulary export failed: {}", cause.toString());
    }
  }

  private static void reportLookupFailure(URI target, Exception cause) {
    if (!lookupFailureReported) {
      lookupFailureReported = true;
      LOG.warn(
          "The FTS vocabulary export {} could not answer the query ({}); falling back to the"
              + " native corpus statistics and removing the unusable export",
          target,
          cause.toString());
    } else {
      LOG.debug("FTS vocabulary lookup failed: {}", cause.toString());
    }
  }

  /** The URI of the export for one dataset version and column. */
  static URI entryUri(URI datasetRoot, long version, String column) {
    String relative =
        RELATIVE_DIRECTORY
            + "/"
            + FtsStatsSidecar.safeTableName(column)
            + "/v"
            + version
            + FILE_EXTENSION;
    String base = datasetRoot.toString();
    if (!base.endsWith("/")) {
      base = base + "/";
    }
    return URI.create(base + relative);
  }

  /** Parses a dataset root, resolving a plain local path against the file system. */
  static Optional<URI> parseRoot(String datasetRoot) {
    return FtsStatsSidecar.parseRoot(datasetRoot);
  }

  /** Parses the export summary advertised by {@code Dataset.writeFtsCorpusStats}. */
  static Optional<Export> parseSummary(String column, URI path, String summary) {
    if (summary == null || summary.isEmpty() || summary.length() > MAX_SUMMARY_BYTES) {
      return Optional.empty();
    }
    JsonNode root;
    try {
      root = MAPPER.readTree(summary);
    } catch (IOException e) {
      return Optional.empty();
    }
    if (root == null || !root.isObject()) {
      return Optional.empty();
    }
    JsonNode numDocs = root.path("num_docs");
    JsonNode totalTokens = root.path("total_tokens");
    JsonNode bytes = root.path("bytes");
    if (!numDocs.isIntegralNumber()
        || !totalTokens.isIntegralNumber()
        || !bytes.isIntegralNumber()
        || bytes.asLong() <= 0) {
      return Optional.empty();
    }
    if (!column.equals(root.path("column").asText())) {
      return Optional.empty();
    }
    String fingerprint = root.path("fingerprint").asText();
    if (fingerprint.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        new Export(
            path,
            fingerprint,
            numDocs.asLong(),
            totalTokens.asLong(),
            root.path("terms").asLong(),
            bytes.asLong()));
  }

  static Stats stats() {
    return COUNTERS.snapshot();
  }

  static void resetForTest() {
    COUNTERS.reset();
    exportFailureReported = false;
    lookupFailureReported = false;
  }

  /** A validated export: where it is and what the native summary reported about it. */
  static final class Export {
    final URI path;
    final String fingerprint;
    final long numDocs;
    final long totalTokens;
    final long terms;
    final long bytes;

    Export(URI path, String fingerprint, long numDocs, long totalTokens, long terms, long bytes) {
      this.path = path;
      this.fingerprint = fingerprint;
      this.numDocs = numDocs;
      this.totalTokens = totalTokens;
      this.terms = terms;
      this.bytes = bytes;
    }

    /** An export that already existed, so its summary is not known in this process. */
    static Export existing(URI path) {
      return new Export(path, "", -1L, -1L, -1L, -1L);
    }
  }

  /** Writes the vocabulary export to the given path and returns the native summary JSON. */
  interface Exporter {
    String export(String outputPath) throws IOException;
  }

  /** Reads the corpus statistics of one query from an exported vocabulary file. */
  interface Lookup {
    String lookup(String column, String queryText, String vocabularyPath) throws IOException;
  }

  /** Existence and cleanup operations; the export itself is written by the native library. */
  interface FileStore {
    boolean exists(URI file) throws IOException;

    void delete(URI file) throws IOException;
  }

  /** An immutable counter snapshot for tests and diagnostics. */
  static final class Stats {
    final long exportAttempts;
    final long exports;
    final long exportFailures;
    final long hits;
    final long misses;
    final long fallbacks;

    Stats(
        long exportAttempts,
        long exports,
        long exportFailures,
        long hits,
        long misses,
        long fallbacks) {
      this.exportAttempts = exportAttempts;
      this.exports = exports;
      this.exportFailures = exportFailures;
      this.hits = hits;
      this.misses = misses;
      this.fallbacks = fallbacks;
    }
  }

  private static final class Counters {
    private final AtomicLong exportAttempts = new AtomicLong();
    private final AtomicLong exports = new AtomicLong();
    private final AtomicLong exportFailures = new AtomicLong();
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong misses = new AtomicLong();
    private final AtomicLong fallbacks = new AtomicLong();

    private Stats snapshot() {
      return new Stats(
          exportAttempts.get(),
          exports.get(),
          exportFailures.get(),
          hits.get(),
          misses.get(),
          fallbacks.get());
    }

    private void reset() {
      exportAttempts.set(0);
      exports.set(0);
      exportFailures.set(0);
      hits.set(0);
      misses.set(0);
      fallbacks.set(0);
    }
  }

  /** Dataset root, version and column: everything the exported file depends on. */
  private static final class Key {
    private final String datasetRoot;
    private final long version;
    private final String column;

    Key(URI datasetRoot, long version, String column) {
      this.datasetRoot = datasetRoot.toString();
      this.version = version;
      this.column = column;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof Key)) {
        return false;
      }
      Key that = (Key) other;
      return version == that.version
          && datasetRoot.equals(that.datasetRoot)
          && column.equals(that.column);
    }

    @Override
    public int hashCode() {
      return java.util.Objects.hash(datasetRoot, version, column);
    }
  }
}
