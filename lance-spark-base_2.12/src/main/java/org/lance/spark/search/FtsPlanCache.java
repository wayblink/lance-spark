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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Process-local driver cache for what a distributed FTS plan resolves per query: the index segments
 * and their fragment coverage, and the corpus statistics.
 *
 * <p>Both are fixed by the dataset version, so the key carries it and a new commit is a new entry.
 * The statistics also depend on the query tokens, which is why the query text is part of their key.
 * Bounded by entry count with least-recently-used eviction.
 */
public final class FtsPlanCache {
  // 64 entries: the text benchmark rotates 20 query texts plus k variants, and the driver-side
  // vocabulary lookup behind a miss was measured at ~0.6 s per new text on the 100M corpus.
  static final int DEFAULT_ENTRIES = 64;

  private static final Cache<String> SEGMENTS = new Cache<>(DEFAULT_ENTRIES);
  private static final Cache<byte[]> STATISTICS = new Cache<>(DEFAULT_ENTRIES);

  private FtsPlanCache() {}

  /** The segment description for this dataset version and column, computed once. */
  public static String segments(
      String dataset, long version, String column, Supplier<String> loader) {
    return SEGMENTS.get(Key.of(dataset, version, column, ""), loader);
  }

  /** The corpus statistics for this dataset version, column and query text, computed once. */
  public static byte[] statistics(
      String dataset, long version, String column, String queryText, Supplier<byte[]> loader) {
    return STATISTICS.get(Key.of(dataset, version, column, queryText), loader);
  }

  static Stats segmentsStats() {
    return SEGMENTS.stats();
  }

  static Stats statisticsStats() {
    return STATISTICS.stats();
  }

  static void resetForTest() {
    SEGMENTS.reset();
    STATISTICS.reset();
  }

  /** Hit and size counters for tests and diagnostics. */
  static final class Stats {
    final long hits;
    final long misses;
    final int entries;

    Stats(long hits, long misses, int entries) {
      this.hits = hits;
      this.misses = misses;
      this.entries = entries;
    }
  }

  /** Dataset, version, column and the query text (empty when the value does not depend on it). */
  private static final class Key {
    private final String dataset;
    private final long version;
    private final String column;
    private final String extra;

    private Key(String dataset, long version, String column, String extra) {
      this.dataset = dataset == null ? "" : dataset;
      this.version = version;
      this.column = column == null ? "" : column;
      this.extra = extra == null ? "" : extra;
    }

    static Key of(String dataset, long version, String column, String extra) {
      return new Key(dataset, version, column, extra);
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
          && dataset.equals(that.dataset)
          && column.equals(that.column)
          && extra.equals(that.extra);
    }

    @Override
    public int hashCode() {
      return java.util.Objects.hash(dataset, version, column, extra);
    }
  }

  private static final class Cache<V> {
    private final LinkedHashMap<Key, V> entries;
    private long hits;
    private long misses;

    Cache(int maxEntries) {
      this.entries =
          new LinkedHashMap<Key, V>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Key, V> eldest) {
              return size() > maxEntries;
            }
          };
    }

    synchronized V get(Key key, Supplier<V> loader) {
      V cached = entries.get(key);
      if (cached != null) {
        hits++;
        return cached;
      }
      misses++;
      V loaded = loader.get();
      entries.put(key, loaded);
      return loaded;
    }

    synchronized Stats stats() {
      return new Stats(hits, misses, entries.size());
    }

    synchronized void reset() {
      entries.clear();
      hits = 0;
      misses = 0;
    }
  }
}
