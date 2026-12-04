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

import java.util.List;

/**
 * Test bridge over the placement seam of {@link LanceDistributedFtsScan}.
 *
 * <p>Local mode has one executor process. An explicit snapshot exercises multiple executors and
 * colocated processes without widening the production surface.
 */
public final class FtsPlacementTestSupport {

  private FtsPlacementTestSupport() {}

  /** Plans {@code scan}'s segments against {@code executors} instead of the session's executors. */
  public static void pinToExecutors(
      LanceDistributedFtsScan scan, List<LanceSearchExecutor> executors) {
    scan.pinToExecutorsForTest(executors);
  }

  /** Groups {@code scan}'s segments into {@code slots} tasks per executor, not executor cores. */
  public static void pinGroupingSlots(LanceDistributedFtsScan scan, int slots) {
    scan.pinGroupingSlotsForTest(slots);
  }
}
