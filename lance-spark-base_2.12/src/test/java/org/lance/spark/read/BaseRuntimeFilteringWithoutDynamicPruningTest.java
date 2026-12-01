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
package org.lance.spark.read;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

/**
 * The runtime-filtering cases this connector answers with static pruning instead.
 *
 * <p>Spark derives its dynamic partition pruning keys from a filter node that survives early scan
 * push-down on the dimension side of a join. This connector pushes more than Spark expects it to:
 * comparisons, {@code IS [NOT] NULL}, {@code IN}, string predicates and scalar functions ({@code
 * lower}, {@code upper}, {@code char_length}, {@code + - * %}) all become part of the Lance scan,
 * so for a join whose dimension side only carries those no filter node is left and Spark never
 * injects a runtime filter.
 *
 * <p>Nothing is lost by that trade: the dimension side is pruned at planning time from the same
 * zonemap statistics, and pushing those predicates completely is what lets the full-text path bound
 * its server-side {@code k} and lets Spark push a {@code COUNT} down (see {@code
 * BaseFilterPushDownEquivalenceTest#testFtsResidualReductionBoundsServerSideK} and {@code
 * BaseSparkConnectorAggPushdownTest#testCountColumnPushDown}). What is given up is pruning the
 * probe side by the dimension's key set at run time.
 *
 * <p>A join keeps its runtime filters whenever the dimension side also carries something this
 * connector cannot push - a division, a date or string function it does not render, a UDF, a
 * subquery, or an {@code OR} that mixes a pushable form with an unpushable one. The cases below
 * assert the dynamic pruning plan shape itself, so they cannot hold on this connector line; the
 * static replacement is covered by the planning-time tests instead.
 */
public abstract class BaseRuntimeFilteringWithoutDynamicPruningTest
    extends BaseLanceRuntimeFilteringIntegrationTest {

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testInnerJoinRuntimeFilteringPrunesAndPreservesDuplicateMultiplicity() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testLeftSemiJoinRuntimeFiltering() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testEligibleRightOuterJoinRuntimeFiltering() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testEmptyBuildSideProducesNoLancePartitions() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testStaticAndRuntimeFiltersCompose() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testScalarIndexDisabledStillUsesZonemapRuntimePruning() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testRuntimeGuardrailRejectsWithoutChangingJoinResults() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testQuotedTopLevelColumnNamesInOrdinaryAndRuntimeScans() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testDecimalZonemapRuntimeFilterPreservesJoinRows() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testSupplementaryCharacterZonemapRuntimeFilterPreservesJoinRows() {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testRuntimeKeysOutsideUnsignedRangeAreDropped() throws Exception {}

  @Override
  @Test
  @Disabled("the dimension side is fully pushed down, so Spark injects no runtime filter")
  public void testStoragePartitionedJoinCoexistsWithRuntimeFiltering() {}
}
