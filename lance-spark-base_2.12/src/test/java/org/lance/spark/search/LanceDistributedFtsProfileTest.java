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

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The probe greps executor logs for one line per FTS segment task, so the field names and units of
 * that line are a contract: milliseconds, one key=value per field, the partition and the segment
 * uuid last. Nothing else on the line may be ambiguous to a parser or to a human reading a log.
 */
class LanceDistributedFtsProfileTest {

  @Test
  void theTaskLineCarriesEveryFieldTheProbeGrepsFor() {
    UUID segment = UUID.fromString("7f961f18-0f6a-4a0d-9d0e-8f8d3f3a1b2c");
    assertEquals(
        "FTS_TASK_METRICS open_ms=12 scanner_ms=21 batch_ms=13 scan_ms=34 rows=200 hits=15 misses=2"
            + " partition=317 segment=7f961f18-0f6a-4a0d-9d0e-8f8d3f3a1b2c fragments=1",
        LanceDistributedFtsPartitionReaderFactory.LanceDistributedFtsPartitionReader
            .taskMetricsLine(
                12_500_000L,
                21_400_000L,
                13_500_000L,
                200L,
                15L,
                2L,
                317,
                Collections.singletonList(segment),
                1));
  }

  @Test
  void aGroupedTaskListsEverySegmentItSearched() {
    UUID first = UUID.fromString("7f961f18-0f6a-4a0d-9d0e-8f8d3f3a1b2c");
    UUID second = UUID.fromString("1a2b3c4d-5e6f-4a0b-8c9d-0e1f2a3b4c5d");
    assertEquals(
        "FTS_TASK_METRICS open_ms=12 scanner_ms=21 batch_ms=13 scan_ms=34 rows=200 hits=15 misses=2"
            + " partition=9 segment=7f961f18-0f6a-4a0d-9d0e-8f8d3f3a1b2c,1a2b3c4d-5e6f-4a0b-8c9d-0e1f2a3b4c5d"
            + " fragments=12",
        LanceDistributedFtsPartitionReaderFactory.LanceDistributedFtsPartitionReader
            .taskMetricsLine(
                12_500_000L,
                21_400_000L,
                13_500_000L,
                200L,
                15L,
                2L,
                9,
                Arrays.asList(first, second),
                12));
  }
}
