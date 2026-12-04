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

import org.apache.spark.SparkContext
import org.apache.spark.scheduler.TaskLocation
import org.slf4j.LoggerFactory

import java.util.{Collections, List => JList}

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** A cache-owning process and its task capacity. Host is used only for Spark location encoding. */
final case class LanceSearchExecutor(executorId: String, host: String, taskSlots: Int)
  extends Serializable {
  require(executorId != null && executorId.nonEmpty, "executor ID must be non-empty")
  require(host != null && host.nonEmpty, "executor host must be non-empty")
  require(taskSlots > 0, "executor task slots must be positive")

  def preferredLocation: String = TaskLocation(host, executorId).toString
}

object LanceSearchExecutor {
  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * A fresh topology snapshot, never part of the version-scoped index metadata cache. Block manager
   * registrations supply live IDs and addresses; the status store supplies resource-aware capacity
   * (including task CPUs). A missing capacity record leaves work unplaced rather than inventing slots.
   */
  def discover(sc: SparkContext): JList[LanceSearchExecutor] = {
    if (sc.isStopped) return Collections.emptyList[LanceSearchExecutor]()
    try {
      val capacity = sc.statusStore.executorList(true)
        .filter(e => !e.isExcluded && e.maxTasks > 0)
        .map(e => e.id -> e.maxTasks).toMap
      val registered = sc.env.blockManager.master.getMemoryStatus.keys.toSeq
        .map(id => (id.executorId, id.host))
      snapshot(registered, capacity, sc.isLocal).asJava
    } catch {
      case NonFatal(error) =>
        logger.warn("Cannot discover search executors; planning without affinity", error)
        Collections.emptyList[LanceSearchExecutor]()
    }
  }

  private[v2] def snapshot(
      registered: Seq[(String, String)],
      capacity: Map[String, Int],
      local: Boolean): Seq[LanceSearchExecutor] = {
    registered.filter { case (id, host) =>
      id != null && id.nonEmpty && host != null && host.nonEmpty &&
      (id != SparkContext.DRIVER_IDENTIFIER || local) && capacity.getOrElse(id, 0) > 0
    }.groupBy(_._1).toSeq.sortBy(_._1).map { case (id, addresses) =>
      LanceSearchExecutor(id, addresses.map(_._2).sorted.head, capacity(id))
    }
  }
}
