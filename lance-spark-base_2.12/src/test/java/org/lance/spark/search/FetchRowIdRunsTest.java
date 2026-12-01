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

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** The row-id range split of the deferred fetch: whole runs, no overlap, no lost row. */
class FetchRowIdRunsTest {

  @Test
  void anEmptyWinnerListHasNoGroups() {
    assertEquals(0, FetchRowIdRuns.groups(new long[0], 8).length);
  }

  @Test
  void oneWinnerIsOneGroup() {
    assertArrayEquals(new int[][] {{0, 1}}, FetchRowIdRuns.groups(new long[] {42L}, 8));
  }

  @Test
  void contiguousRowIdsStayInOneGroupHoweverManyTheyAre() {
    long[] rowIds = new long[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    assertArrayEquals(new int[][] {{0, 10}}, FetchRowIdRuns.groups(rowIds, 8));
  }

  @Test
  void aGapStartsANewRunAndTheTaskCapBoundsTheGroupCount() {
    // Three contiguous runs, and a cap of eight cannot split a run, so three groups.
    long[] rowIds = new long[] {0, 1, 5, 6, 7, 20, 21, 22, 23};
    int[][] groups = FetchRowIdRuns.groups(rowIds, 8);
    assertArrayEquals(new int[][] {{0, 2}, {2, 5}, {5, 9}}, groups);
    assertEquals(3, groups.length);

    // A cap of two merges whole runs: no group cuts a range.
    int[][] two = FetchRowIdRuns.groups(rowIds, 2);
    assertEquals(2, two.length);
    assertEquals(0, two[0][0]);
    assertEquals(2, two[0][1]);
    assertEquals(2, two[1][0]);
    assertEquals(9, two[1][1]);
  }

  @Test
  void duplicatesOfOneRowStayInOneRun() {
    // The same row can win for several batch queries; it is one row-id range, not a gap.
    long[] rowIds = new long[] {0, 0, 1, 5};
    assertArrayEquals(new int[][] {{0, 3}, {3, 4}}, FetchRowIdRuns.groups(rowIds, 8));
  }

  @Test
  void aSingleTaskCoversEveryRun() {
    long[] rowIds = new long[] {0, 1, 5, 6, 20};
    assertArrayEquals(new int[][] {{0, 5}}, FetchRowIdRuns.groups(rowIds, 1));
    assertArrayEquals(new int[][] {{0, 5}}, FetchRowIdRuns.groups(rowIds, 0));
  }

  @Test
  void groupsCoverEveryPositionExactlyOnce() {
    long[] rowIds = new long[] {0, 2, 3, 9, 10, 11, 40, 41};
    int[][] groups = FetchRowIdRuns.groups(rowIds, 3);
    Set<Integer> seen = new HashSet<>();
    int next = 0;
    for (int[] group : groups) {
      assertEquals(next, group[0], "groups must be contiguous in the sorted array");
      next = group[1];
      for (int i = group[0]; i < group[1]; i++) {
        assertEquals(true, seen.add(i), "position " + i + " appears twice");
      }
      if (group[0] < group[1]) {
        long first = rowIds[group[0]];
        long last = rowIds[group[1] - 1];
        assertEquals(
            true, last - first + 1 >= group[1] - group[0], "a group stays within its rows");
      }
    }
    assertEquals(rowIds.length, next);
    assertEquals(rowIds.length, seen.size());
  }
}
