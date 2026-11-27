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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FtsStatsSidecarTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String SEGMENTS_JSON =
      "{\"segments\":[{\"uuid\":\"61d3b6e6-0b6d-4f73-9c2a-3f33c4b9a1a0\",\"fragments\":[0,1]}],"
          + "\"totalFragments\":2,\"coveredFragments\":2}";
  private static final String QUERY = "alpha beta";
  private static final byte[] STATISTICS =
      "{\"total_tokens\":9,\"num_docs\":6,\"token_docs\":{\"alpha\":5,\"beta\":3}}"
          .getBytes(StandardCharsets.UTF_8);
  private static final long VERSION = 7L;
  private static final String COLUMN = "body";

  @TempDir Path tempDir;

  private URI datasetRoot;
  private String fingerprint;
  private FtsStatsSidecar sidecar;

  @BeforeEach
  void setUp() {
    datasetRoot = tempDir.resolve("table.lance").toUri();
    fingerprint = FtsStatsSidecar.fingerprint(SEGMENTS_JSON);
    sidecar = new FtsStatsSidecar(new HadoopSidecarStore());
  }

  @Test
  void roundTripsTheStatisticsForTheSameIndexState() throws Exception {
    assertEquals(
        FtsStatsSidecar.WriteOutcome.WRITTEN,
        sidecar.write(datasetRoot, VERSION, COLUMN, QUERY, fingerprint, STATISTICS));

    Optional<byte[]> read = sidecar.read(datasetRoot, VERSION, COLUMN, QUERY, fingerprint);
    assertTrue(read.isPresent(), "the entry must be readable back");
    assertEquals(MAPPER.readTree(STATISTICS), MAPPER.readTree(read.get()));
  }

  @Test
  void aDifferentQueryVersionOrIndexStateIsAMiss() throws Exception {
    sidecar.write(datasetRoot, VERSION, COLUMN, QUERY, fingerprint, STATISTICS);

    assertFalse(
        sidecar.read(datasetRoot, VERSION, COLUMN, "gamma", fingerprint).isPresent(),
        "a new query needs its own statistics");
    assertFalse(
        sidecar.read(datasetRoot, VERSION + 1, COLUMN, QUERY, fingerprint).isPresent(),
        "a new dataset version invalidates the entry");
    assertFalse(
        sidecar
            .read(datasetRoot, VERSION, COLUMN, QUERY, FtsStatsSidecar.fingerprint("other"))
            .isPresent(),
        "a rebuilt index invalidates the entry");
  }

  @Test
  void writingTwiceKeepsTheFirstEntry() throws Exception {
    sidecar.write(datasetRoot, VERSION, COLUMN, QUERY, fingerprint, STATISTICS);
    byte[] other = "{\"total_tokens\":1,\"num_docs\":1,\"token_docs\":{}}".getBytes("UTF-8");

    assertEquals(
        FtsStatsSidecar.WriteOutcome.ALREADY_PRESENT,
        sidecar.write(datasetRoot, VERSION, COLUMN, QUERY, fingerprint, other),
        "the entry is immutable, so a second write is skipped instead of racing");
    assertEquals(
        MAPPER.readTree(STATISTICS),
        MAPPER.readTree(sidecar.read(datasetRoot, VERSION, COLUMN, QUERY, fingerprint).get()));
  }

  @Test
  void aCorruptEntryIsTreatedAsAMiss() {
    FtsStatsSidecar corrupt =
        new FtsStatsSidecar(new FixedStore("{not json".getBytes(StandardCharsets.UTF_8)));

    assertFalse(
        corrupt.read(datasetRoot, VERSION, COLUMN, QUERY, fingerprint).isPresent(),
        "a damaged entry must be recomputed, not trusted");
  }

  @Test
  void invalidStatisticsAreNotPersisted() throws Exception {
    byte[] notAStatisticsPayload = "not json".getBytes(StandardCharsets.UTF_8);

    assertEquals(
        FtsStatsSidecar.WriteOutcome.INVALID_PAYLOAD,
        sidecar.write(datasetRoot, VERSION, COLUMN, QUERY, fingerprint, notAStatisticsPayload));
    assertFalse(
        sidecar.read(datasetRoot, VERSION, COLUMN, QUERY, fingerprint).isPresent(),
        "nothing readable must have been written");
  }

  @Test
  void storeFailuresDegradeToAMiss() {
    FtsStatsSidecar failing = new FtsStatsSidecar(new FailingStore());

    assertFalse(
        failing.read(datasetRoot, VERSION, COLUMN, QUERY, fingerprint).isPresent(),
        "a read failure is a cache miss, never a query failure");
    assertEquals(
        FtsStatsSidecar.WriteOutcome.FAILED,
        failing.write(datasetRoot, VERSION, COLUMN, QUERY, fingerprint, STATISTICS));
  }

  @Test
  void theEntryLivesOutsideTheDirectoriesLanceManages() {
    String path = FtsStatsSidecar.entryUri(datasetRoot, VERSION, COLUMN, QUERY).getPath();

    assertTrue(path.startsWith(datasetRoot.getPath()), path);
    assertTrue(path.contains("/_lance_spark/fts_stats/"), path);
    assertFalse(
        path.contains("/_indices/"), "cleanup_old_versions may delete unreferenced indices");
    assertTrue(path.endsWith(".json"), path);
  }

  private static final class FixedStore implements SidecarStore {
    private final byte[] data;

    FixedStore(byte[] data) {
      this.data = data;
    }

    @Override
    public byte[] read(URI entry) {
      return data;
    }

    @Override
    public boolean write(URI entry, byte[] newData) {
      return true;
    }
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
