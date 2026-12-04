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

import org.apache.spark.sql.execution.datasources.v2.LanceSearchExecutor;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SegmentAffinityTest {
  private static final List<LanceSearchExecutor> EXECUTORS =
      Arrays.asList(
          new LanceSearchExecutor("1", "shared-host", 2),
          new LanceSearchExecutor("2", "shared-host", 4),
          new LanceSearchExecutor("3", "other-host", 1));

  @Test
  void sharedHostExecutorsMustRemainSeparateTargets() {
    Set<String> picked = new HashSet<>();
    for (int i = 0; i < 1000; i++) {
      picked.add(SegmentAffinity.preferredExecutor("segment-" + i, EXECUTORS)[0]);
    }
    assertEquals(
        new HashSet<>(
            Arrays.asList(
                "executor_shared-host_1", "executor_shared-host_2", "executor_other-host_3")),
        picked);
  }

  @Test
  void ownershipDependsOnExecutorIdRatherThanHostCapacityOrDiscoveryOrder() {
    List<LanceSearchExecutor> changed =
        Arrays.asList(
            new LanceSearchExecutor("3", "new-address", 9),
            new LanceSearchExecutor("2", "new-address", 1),
            new LanceSearchExecutor("1", "new-address", 6));
    for (int i = 0; i < 1000; i++) {
      String key = "segment-" + i;
      assertEquals(
          SegmentAffinity.executorFor(key, EXECUTORS).executorId(),
          SegmentAffinity.executorFor(key, changed).executorId());
    }
  }

  @Test
  void additionOnlyMovesOwnershipToTheNewExecutorAndRemovalOnlyMovesItsUnits() {
    LanceSearchExecutor added = new LanceSearchExecutor("4", "shared-host", 2);
    List<LanceSearchExecutor> expanded = new ArrayList<>(EXECUTORS);
    expanded.add(added);
    List<LanceSearchExecutor> reduced = EXECUTORS.subList(1, EXECUTORS.size());
    int moved = 0;
    for (int i = 0; i < 1000; i++) {
      String key = "segment-" + i;
      String before = SegmentAffinity.executorFor(key, EXECUTORS).executorId();
      String after = SegmentAffinity.executorFor(key, expanded).executorId();
      if (!before.equals(after)) {
        moved++;
        assertEquals("4", after);
      }
      String removed = SegmentAffinity.executorFor(key, reduced).executorId();
      if (!before.equals("1")) assertEquals(before, removed);
    }
    assertTrue(moved > 0 && moved < 1000);
  }

  @Test
  void nothingIsPreferredWithoutTopologyOrAUnitKey() {
    assertEquals(0, SegmentAffinity.preferredExecutor("segment", Collections.emptyList()).length);
    assertEquals(0, SegmentAffinity.preferredExecutor(null, EXECUTORS).length);
  }
}
