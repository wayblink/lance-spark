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

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FtsPlanCacheTest {

  @BeforeEach
  void clearCache() {
    FtsPlanCache.resetForTest();
  }

  @Test
  void statisticsAreComputedOncePerVersionAndQuery() {
    AtomicInteger loads = new AtomicInteger();
    byte[] first =
        FtsPlanCache.statistics(
            "ds", 7, "body", "alpha", () -> bytes(loads.incrementAndGet(), "alpha"));
    byte[] second =
        FtsPlanCache.statistics(
            "ds", 7, "body", "alpha", () -> bytes(loads.incrementAndGet(), "alpha"));

    assertSame(first, second, "the same key must serve the cached payload");
    assertEquals(1, loads.get());
    FtsPlanCache.Stats stats = FtsPlanCache.statisticsStats();
    assertEquals(1, stats.hits);
    assertEquals(1, stats.misses);
  }

  @Test
  void aNewVersionOrQueryIsANewEntry() {
    AtomicInteger loads = new AtomicInteger();
    byte[] v7 =
        FtsPlanCache.statistics(
            "ds", 7, "body", "alpha", () -> bytes(loads.incrementAndGet(), "a"));
    byte[] v8 =
        FtsPlanCache.statistics(
            "ds", 8, "body", "alpha", () -> bytes(loads.incrementAndGet(), "b"));
    byte[] otherQuery =
        FtsPlanCache.statistics("ds", 7, "body", "beta", () -> bytes(loads.incrementAndGet(), "c"));

    assertTrue(!java.util.Arrays.equals(v7, v8), "a new version must not reuse the statistics");
    assertTrue(
        !java.util.Arrays.equals(v7, otherQuery),
        "different query tokens need their own statistics");
    assertEquals(3, loads.get());
  }

  @Test
  void segmentDescriptionsAreCachedPerVersion() {
    AtomicInteger loads = new AtomicInteger();
    String first =
        FtsPlanCache.segments("ds", 3, "body", () -> "segments-" + loads.incrementAndGet());
    String second =
        FtsPlanCache.segments("ds", 3, "body", () -> "segments-" + loads.incrementAndGet());
    String nextVersion =
        FtsPlanCache.segments("ds", 4, "body", () -> "segments-" + loads.incrementAndGet());

    assertEquals("segments-1", first);
    assertEquals(first, second);
    assertEquals("segments-2", nextVersion);
    assertEquals(2, loads.get());
  }

  @Test
  void entriesAreBounded() {
    for (int i = 0; i < FtsPlanCache.DEFAULT_ENTRIES + 4; i++) {
      int value = i;
      FtsPlanCache.statistics("ds", i, "body", "alpha", () -> bytes(value, "q"));
    }
    FtsPlanCache.Stats stats = FtsPlanCache.statisticsStats();
    assertEquals(FtsPlanCache.DEFAULT_ENTRIES, stats.entries);
    assertEquals(FtsPlanCache.DEFAULT_ENTRIES + 4, stats.misses);
  }

  private static byte[] bytes(int value, String suffix) {
    return (value + ":" + suffix).getBytes(StandardCharsets.UTF_8);
  }
}
