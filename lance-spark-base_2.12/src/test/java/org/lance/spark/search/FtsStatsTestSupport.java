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

/**
 * Test bridge over the package-private FTS statistics cache.
 *
 * <p>The driver-side counters are process wide, so a Spark SQL test cannot read them directly from
 * another package. This helper exposes a small snapshot without widening the production surface.
 */
public final class FtsStatsTestSupport {

  private FtsStatsTestSupport() {}

  /**
   * Clears the in-memory plan cache and the counters. Sidecar files on disk are kept, which is how
   * a test simulates a new driver planning the same query.
   */
  public static void reset() {
    FtsPlanCache.resetForTest();
    FtsStatsCache.resetForTest();
  }

  /** The planning counters collected since the last {@link #reset()}. */
  public static Snapshot snapshot() {
    FtsPlanCache.Stats memory = FtsPlanCache.statisticsStats();
    FtsStatsCache.Stats sidecar = FtsStatsCache.stats();
    FtsVocabularySidecar.Stats vocabulary = FtsVocabularySidecar.stats();
    return new Snapshot(
        memory.hits,
        memory.misses,
        sidecar.sidecarHits,
        sidecar.sidecarMisses,
        sidecar.sidecarWrites,
        sidecar.sidecarWriteFailures,
        sidecar.nativeLoads,
        vocabulary.exports,
        vocabulary.exportFailures,
        vocabulary.hits,
        vocabulary.misses,
        vocabulary.fallbacks,
        vocabulary.builtHits,
        vocabulary.builtMisses);
  }

  /** An immutable view of the planning counters. */
  public static final class Snapshot {
    public final long memoryHits;
    public final long memoryMisses;
    public final long sidecarHits;
    public final long sidecarMisses;
    public final long sidecarWrites;
    public final long sidecarWriteFailures;
    public final long nativeLoads;
    public final long vocabularyExports;
    public final long vocabularyExportFailures;
    public final long vocabularyHits;
    public final long vocabularyMisses;
    public final long vocabularyFallbacks;

    /** Decisions where the table persisted by the FTS index build was adopted. */
    public final long vocabularyBuiltHits;

    /** Plans whose FTS index has no usable build-time table, so the connector exports one. */
    public final long vocabularyBuiltMisses;

    Snapshot(
        long memoryHits,
        long memoryMisses,
        long sidecarHits,
        long sidecarMisses,
        long sidecarWrites,
        long sidecarWriteFailures,
        long nativeLoads,
        long vocabularyExports,
        long vocabularyExportFailures,
        long vocabularyHits,
        long vocabularyMisses,
        long vocabularyFallbacks,
        long vocabularyBuiltHits,
        long vocabularyBuiltMisses) {
      this.memoryHits = memoryHits;
      this.memoryMisses = memoryMisses;
      this.sidecarHits = sidecarHits;
      this.sidecarMisses = sidecarMisses;
      this.sidecarWrites = sidecarWrites;
      this.sidecarWriteFailures = sidecarWriteFailures;
      this.nativeLoads = nativeLoads;
      this.vocabularyExports = vocabularyExports;
      this.vocabularyExportFailures = vocabularyExportFailures;
      this.vocabularyHits = vocabularyHits;
      this.vocabularyMisses = vocabularyMisses;
      this.vocabularyFallbacks = vocabularyFallbacks;
      this.vocabularyBuiltHits = vocabularyBuiltHits;
      this.vocabularyBuiltMisses = vocabularyBuiltMisses;
    }
  }
}
