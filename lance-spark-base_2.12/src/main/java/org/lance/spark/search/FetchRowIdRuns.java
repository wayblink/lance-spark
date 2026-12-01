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

import java.util.ArrayList;
import java.util.List;

/**
 * Splits a row-id-sorted array of winners into fetch tasks at the boundaries of contiguous row-id
 * runs.
 *
 * <p>The cost of a fetch task is dominated by its fixed part - opening the dataset, one {@code
 * takeRows} RPC, scheduling - not by its row count. A row-id list that is one contiguous range is
 * one request however many rows it has, so the useful unit is the number of discontiguous ranges: a
 * run boundary is where a new task can start without cutting a range in half.
 *
 * <p>{@link #groups} returns {@code [start, end)} offsets into the sorted array. Each group spans
 * whole runs only, and the groups are balanced by run count. With an empty array there are no
 * groups; with one run, or a non-positive task cap, there is one group covering every row.
 */
public final class FetchRowIdRuns {
  private FetchRowIdRuns() {}

  /**
   * @param sortedRowIds row ids in ascending order; duplicates (the same row winning for several
   *     batch queries) are allowed and stay in the same run
   * @param maxTasks upper bound on the group count; values below 1 mean a single group
   */
  public static int[][] groups(long[] sortedRowIds, int maxTasks) {
    if (sortedRowIds == null || sortedRowIds.length == 0) {
      return new int[0][];
    }
    List<Integer> runStarts = new ArrayList<>();
    for (int i = 0; i < sortedRowIds.length; i++) {
      if (i == 0
          || (sortedRowIds[i] != sortedRowIds[i - 1]
              && sortedRowIds[i] != sortedRowIds[i - 1] + 1)) {
        runStarts.add(i);
      }
    }
    int runs = runStarts.size();
    int target = Math.max(1, Math.min(maxTasks, runs));
    int[][] groups = new int[target][];
    for (int group = 0; group < target; group++) {
      int runFrom = (int) ((long) group * runs / target);
      int runTo = (int) ((long) (group + 1) * runs / target);
      int start = runStarts.get(runFrom);
      int end = runTo < runs ? runStarts.get(runTo) : sortedRowIds.length;
      groups[group] = new int[] {start, end};
    }
    return groups;
  }
}
