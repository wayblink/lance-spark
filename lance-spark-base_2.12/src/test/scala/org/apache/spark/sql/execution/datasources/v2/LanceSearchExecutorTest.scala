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
package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.{SparkConf, SparkContext, SparkEnv}
import org.apache.spark.scheduler.{ExecutorCacheTaskLocation, TaskLocation}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test

import scala.collection.JavaConverters._

class LanceSearchExecutorTest {
  @Test
  def snapshotKeepsColocatedExecutorsAndExcludesOnlyTheDriverId(): Unit = {
    val registered = Seq(
      "driver" -> "shared",
      "1" -> "shared",
      "2" -> "shared",
      "unreported" -> "shared",
      "no-slots" -> "shared")
    val capacity = Map("driver" -> 2, "1" -> 1, "2" -> 3, "stale" -> 4, "no-slots" -> 0)
    val executors = LanceSearchExecutor.snapshot(registered, capacity, local = false)
    assertEquals(Seq("1", "2"), executors.map(_.executorId))
    assertEquals(Seq(1, 3), executors.map(_.taskSlots))
    executors.foreach { executor =>
      val location =
        TaskLocation(executor.preferredLocation).asInstanceOf[ExecutorCacheTaskLocation]
      assertEquals("shared", location.host)
      assertEquals(executor.executorId, location.executorId)
    }
    assertTrue(LanceSearchExecutor.snapshot(registered, Map.empty, local = false).isEmpty)
  }

  @Test
  def localSparkReportsTaskCpuAwareCapacityAndUnderstandsExecutorPreferences(): Unit = {
    val sc = new SparkContext(new SparkConf(false)
      .setMaster("local[4]")
      .setAppName("lance-executor-placement-test")
      .set("spark.task.cpus", "2")
      .set("spark.ui.enabled", "false"))
    try {
      sc.listenerBus.waitUntilEmpty(10000)
      val executors = LanceSearchExecutor.discover(sc).asScala
      assertEquals(1, executors.size)
      val executor = executors.head
      assertEquals("driver", executor.executorId)
      assertEquals(2, executor.taskSlots)
      val preferred = sc.makeRDD(Seq((1, Seq(executor.preferredLocation))))
      assertEquals(Seq("driver"), preferred.map(_ => SparkEnv.get.executorId).collect().toSeq)
    } finally sc.stop()
    assertTrue(LanceSearchExecutor.discover(sc).isEmpty)
  }
}
