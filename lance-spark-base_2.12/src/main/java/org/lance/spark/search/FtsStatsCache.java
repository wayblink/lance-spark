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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Driver-side cache for the corpus statistics of a distributed full-text search.
 *
 * <p>Resolution order, cheapest first:
 *
 * <ol>
 *   <li>the in-process {@link FtsPlanCache}, keyed by dataset URI, version, column and query text;
 *   <li>the per-version {@link FtsVocabularySidecar}, which answers a new query by tokenizing it
 *       natively and looking the tokens up in one term table: the one the FTS index build persisted
 *       when it exists, otherwise one the sidecar exports;
 *   <li>the dataset's {@link FtsStatsSidecar}, keyed by version, column, query text and a
 *       fingerprint of the index segments;
 *   <li>a native {@code Dataset.ftsCorpusStatistics} computation, whose result is written back to
 *       the sidecar when the table is writable.
 * </ol>
 *
 * <p>The key carries the dataset version, so a commit is a new entry; the sidecar additionally
 * checks the segment fingerprint, so an index rebuild that keeps the path is a miss as well. Every
 * sidecar failure (missing credentials, read-only table, an unsupported file system) degrades to
 * the native computation: persistence is an optimization and never participates in correctness.
 */
final class FtsStatsCache {
  private static final Logger LOG = LoggerFactory.getLogger(FtsStatsCache.class);
  private static final Counters COUNTERS = new Counters();

  private static volatile FtsStatsSidecar sidecar;
  private static volatile FtsVocabularySidecar vocabulary;
  private static volatile boolean writeFailureReported;

  private FtsStatsCache() {}

  /**
   * The statistics for one query, from memory, the sidecar or {@code nativeLoader}, in that order.
   *
   * @param cacheKey identity used by the in-process cache, normally the dataset URI
   * @param datasetRoot the dataset's physical root, where the sidecar lives
   * @param version the dataset version the statistics belong to
   * @param column the FTS column
   * @param queryText the literal query text the tokens come from
   * @param segmentsJson the current {@code ftsIndexSegments(column)} payload, used as fingerprint
   * @param nativeLoader computes the statistics when no cache can answer
   */
  static byte[] statistics(
      String cacheKey,
      String datasetRoot,
      long version,
      String column,
      String queryText,
      String segmentsJson,
      Supplier<byte[]> nativeLoader) {
    return statistics(
        cacheKey, datasetRoot, version, column, queryText, segmentsJson, null, nativeLoader);
  }

  /**
   * The statistics for one query, from memory, the vocabulary export, the per-query sidecar or
   * {@code nativeLoader}, in that order.
   *
   * <p>{@code vocabularyLoader} is {@code null} when the vocabulary export is disabled or cannot be
   * addressed at all; a present loader returns the same statistics payload the native computation
   * would, so the executor cannot tell which path produced it.
   */
  static byte[] statistics(
      String cacheKey,
      String datasetRoot,
      long version,
      String column,
      String queryText,
      String segmentsJson,
      Supplier<Optional<byte[]>> vocabularyLoader,
      Supplier<byte[]> nativeLoader) {
    return FtsPlanCache.statistics(
        cacheKey,
        version,
        column,
        queryText,
        () ->
            load(
                datasetRoot,
                version,
                column,
                queryText,
                segmentsJson,
                vocabularyLoader,
                nativeLoader));
  }

  /** Counters for tests and diagnostics. */
  static Stats stats() {
    return COUNTERS.snapshot();
  }

  static void resetForTest() {
    COUNTERS.reset();
    sidecar = null;
    vocabulary = null;
    writeFailureReported = false;
    FtsVocabularySidecar.resetForTest();
  }

  static void setSidecarForTest(FtsStatsSidecar testSidecar) {
    sidecar = testSidecar;
  }

  /** The vocabulary sidecar; package-private so the scan can plan with it. */
  static FtsVocabularySidecar vocabulary() {
    FtsVocabularySidecar current = vocabulary;
    if (current == null) {
      synchronized (FtsStatsCache.class) {
        current = vocabulary;
        if (current == null) {
          current = new FtsVocabularySidecar(new HadoopVocabularyStore());
          vocabulary = current;
        }
      }
    }
    return current;
  }

  private static byte[] load(
      String datasetRoot,
      long version,
      String column,
      String queryText,
      String segmentsJson,
      Supplier<Optional<byte[]>> vocabularyLoader,
      Supplier<byte[]> nativeLoader) {
    if (vocabularyLoader != null) {
      Optional<byte[]> fromVocabulary = vocabularyLoader.get();
      if (fromVocabulary.isPresent()) {
        LOG.debug(
            "FTS corpus statistics served from the vocabulary export: column={}, version={}",
            column,
            version);
        return fromVocabulary.get();
      }
    }

    Optional<URI> root = FtsStatsSidecar.parseRoot(datasetRoot);
    if (!root.isPresent() || !DistributedFtsSettings.sidecarEnabled()) {
      COUNTERS.nativeLoads.incrementAndGet();
      return nativeLoader.get();
    }

    FtsStatsSidecar store = sidecar();
    String fingerprint = FtsStatsSidecar.fingerprint(segmentsJson);
    Optional<byte[]> persisted = store.read(root.get(), version, column, queryText, fingerprint);
    if (persisted.isPresent()) {
      COUNTERS.sidecarHits.incrementAndGet();
      LOG.debug(
          "FTS corpus statistics served from the sidecar: column={}, version={}", column, version);
      return persisted.get();
    }

    COUNTERS.sidecarMisses.incrementAndGet();
    COUNTERS.nativeLoads.incrementAndGet();
    byte[] statistics = nativeLoader.get();
    persist(store, root.get(), version, column, queryText, fingerprint, statistics);
    return statistics;
  }

  private static void persist(
      FtsStatsSidecar store,
      URI root,
      long version,
      String column,
      String queryText,
      String fingerprint,
      byte[] statistics) {
    switch (store.write(root, version, column, queryText, fingerprint, statistics)) {
      case WRITTEN:
        COUNTERS.sidecarWrites.incrementAndGet();
        LOG.info(
            "Persisted FTS corpus statistics to {}",
            FtsStatsSidecar.entryUri(root, version, column, queryText));
        break;
      case ALREADY_PRESENT:
        COUNTERS.sidecarSkipped.incrementAndGet();
        break;
      case INVALID_PAYLOAD:
        COUNTERS.sidecarWriteFailures.incrementAndGet();
        LOG.debug("The native FTS statistics payload is not a JSON object; not persisted");
        break;
      case FAILED:
        COUNTERS.sidecarWriteFailures.incrementAndGet();
        reportWriteFailure(root);
        break;
      default:
        break;
    }
  }

  /** Warns once per JVM, because a read-only table would otherwise log on every new query. */
  private static void reportWriteFailure(URI root) {
    if (!writeFailureReported) {
      writeFailureReported = true;
      LOG.warn(
          "Could not persist the FTS statistics sidecar under {}; planning keeps using the"
              + " in-memory cache for this dataset",
          root);
    }
  }

  private static FtsStatsSidecar sidecar() {
    FtsStatsSidecar current = sidecar;
    if (current == null) {
      synchronized (FtsStatsCache.class) {
        current = sidecar;
        if (current == null) {
          current = new FtsStatsSidecar(new HadoopSidecarStore());
          sidecar = current;
        }
      }
    }
    return current;
  }

  /** An immutable counter snapshot. */
  static final class Stats {
    final long sidecarHits;
    final long sidecarMisses;
    final long sidecarWrites;
    final long sidecarSkipped;
    final long sidecarWriteFailures;
    final long nativeLoads;

    Stats(
        long sidecarHits,
        long sidecarMisses,
        long sidecarWrites,
        long sidecarSkipped,
        long sidecarWriteFailures,
        long nativeLoads) {
      this.sidecarHits = sidecarHits;
      this.sidecarMisses = sidecarMisses;
      this.sidecarWrites = sidecarWrites;
      this.sidecarSkipped = sidecarSkipped;
      this.sidecarWriteFailures = sidecarWriteFailures;
      this.nativeLoads = nativeLoads;
    }
  }

  private static final class Counters {
    private final AtomicLong sidecarHits = new AtomicLong();
    private final AtomicLong sidecarMisses = new AtomicLong();
    private final AtomicLong sidecarWrites = new AtomicLong();
    private final AtomicLong sidecarSkipped = new AtomicLong();
    private final AtomicLong sidecarWriteFailures = new AtomicLong();
    private final AtomicLong nativeLoads = new AtomicLong();

    private Stats snapshot() {
      return new Stats(
          sidecarHits.get(),
          sidecarMisses.get(),
          sidecarWrites.get(),
          sidecarSkipped.get(),
          sidecarWriteFailures.get(),
          nativeLoads.get());
    }

    private void reset() {
      sidecarHits.set(0);
      sidecarMisses.set(0);
      sidecarWrites.set(0);
      sidecarSkipped.set(0);
      sidecarWriteFailures.set(0);
      nativeLoads.set(0);
    }
  }
}
