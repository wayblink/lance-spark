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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class FtsStatsCacheTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String SEGMENTS_JSON =
      "{\"segments\":[{\"uuid\":\"61d3b6e6-0b6d-4f73-9c2a-3f33c4b9a1a0\",\"fragments\":[0]}],"
          + "\"totalFragments\":1,\"coveredFragments\":1}";
  private static final String QUERY = "alpha beta";
  private static final byte[] STATISTICS =
      "{\"total_tokens\":9,\"num_docs\":6,\"token_docs\":{\"alpha\":5,\"beta\":3}}"
          .getBytes(StandardCharsets.UTF_8);
  private static final String PLAN_KEY = "file:/tmp/table.lance";

  @TempDir Path tempDir;

  private String datasetRoot;
  private AtomicInteger nativeLoads;

  @BeforeEach
  void setUp() {
    FtsPlanCache.resetForTest();
    FtsStatsCache.resetForTest();
    datasetRoot = tempDir.resolve("table.lance").toUri().toString();
    nativeLoads = new AtomicInteger();
  }

  @AfterEach
  void tearDown() {
    FtsStatsCache.resetForTest();
  }

  @Test
  void theSecondPlanReusesTheInMemoryStatistics() {
    byte[] first = load();
    byte[] second = load();

    assertSame(first, second, "the plan cache must hand back the same payload");
    assertEquals(1, nativeLoads.get());
    FtsStatsCache.Stats stats = FtsStatsCache.stats();
    assertEquals(1, stats.nativeLoads);
    assertEquals(1, stats.sidecarMisses);
    assertEquals(0, stats.sidecarHits);
    assertEquals(1, stats.sidecarWrites);
    assertEquals(1, FtsPlanCache.statisticsStats().hits);
  }

  @Test
  void aFreshPlanningInstanceReadsTheSidecar() throws Exception {
    byte[] first = load();
    FtsPlanCache.resetForTest();

    byte[] reread = load();

    assertEquals(MAPPER.readTree(first), MAPPER.readTree(reread));
    assertEquals(1, nativeLoads.get(), "the sidecar must replace the native statistics scan");
    FtsStatsCache.Stats stats = FtsStatsCache.stats();
    assertEquals(1, stats.sidecarHits);
    assertEquals(1, stats.nativeLoads);
  }

  @Test
  void aFailingStoreFallsBackToTheNativeLoader() throws Exception {
    FtsStatsCache.setSidecarForTest(new FtsStatsSidecar(new FailingStore()));

    byte[] result = load();

    assertEquals(MAPPER.readTree(STATISTICS), MAPPER.readTree(result));
    assertEquals(1, nativeLoads.get());
    FtsStatsCache.Stats stats = FtsStatsCache.stats();
    assertEquals(1, stats.sidecarMisses);
    assertEquals(1, stats.sidecarWriteFailures);
  }

  @Test
  void aVocabularyHitSkipsBothTheSidecarAndTheNativeLoader() throws Exception {
    byte[] result =
        FtsStatsCache.statistics(
            PLAN_KEY,
            datasetRoot,
            7L,
            "body",
            QUERY,
            SEGMENTS_JSON,
            () -> java.util.Optional.of(STATISTICS),
            () -> {
              nativeLoads.incrementAndGet();
              return STATISTICS;
            });

    assertEquals(MAPPER.readTree(STATISTICS), MAPPER.readTree(result));
    assertEquals(0, nativeLoads.get(), "the vocabulary payload is the statistics");
    FtsStatsCache.Stats stats = FtsStatsCache.stats();
    assertEquals(0, stats.nativeLoads);
    assertEquals(0, stats.sidecarMisses, "a vocabulary hit must not read the per-query sidecar");
    assertEquals(0, stats.sidecarWrites);
  }

  private byte[] load() {
    return FtsStatsCache.statistics(
        PLAN_KEY,
        datasetRoot,
        7L,
        "body",
        QUERY,
        SEGMENTS_JSON,
        () -> {
          nativeLoads.incrementAndGet();
          return STATISTICS;
        });
  }

  private static final class FailingStore implements SidecarStore {
    @Override
    public byte[] read(URI entry) throws IOException {
      throw new IOException("read denied");
    }

    @Override
    public boolean write(URI entry, byte[] data) throws IOException {
      throw new IOException("write denied");
    }
  }
}
